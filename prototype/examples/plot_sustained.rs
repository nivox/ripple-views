//! Sustained-load timelines; backend durations are occupied call time, not CPU.
use plotters::{coord::Shift, prelude::*};
use ripple_views::{Error, Result};
use serde_json::Value;
use std::io::BufRead;
type Area<'a> = DrawingArea<SVGBackend<'a>, Shift>;
type Series = (&'static str, RGBColor, Vec<(f64, f64)>);
fn error(e: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("plot: {e}"))
}
fn value(row: &Value, path: &str) -> Result<f64> {
    row.pointer(path)
        .and_then(Value::as_f64)
        .ok_or_else(|| Error::Invalid(format!("missing {path}")))
}
fn panel(area: &Area<'_>, title: &str, label: &str, seconds: f64, series: &[Series]) -> Result<()> {
    let high = series
        .iter()
        .flat_map(|(_, _, points)| points.iter().map(|(_, y)| *y))
        .fold(0.0, f64::max)
        .max(1.0)
        * 1.12;
    let mut chart = ChartBuilder::on(area)
        .caption(title, ("sans-serif", 21))
        .margin(15)
        .x_label_area_size(40)
        .y_label_area_size(65)
        .build_cartesian_2d(0.0..seconds, 0.0..high)
        .map_err(error)?;
    chart
        .configure_mesh()
        .x_desc("Seconds of offered load")
        .y_desc(label)
        .label_style(("sans-serif", 14))
        .axis_desc_style(("sans-serif", 14))
        .light_line_style(RGBColor(235, 239, 244))
        .draw()
        .map_err(error)?;
    for (name, color, points) in series {
        let color = *color;
        chart
            .draw_series(LineSeries::new(points.clone(), color.stroke_width(2)))
            .map_err(error)?
            .label(*name)
            .legend(move |(x, y)| {
                PathElement::new(vec![(x, y), (x + 22, y)], color.stroke_width(2))
            });
    }
    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .background_style(WHITE.mix(0.9))
        .border_style(RGBColor(215, 220, 230))
        .label_font(("sans-serif", 13))
        .draw()
        .map_err(error)?;
    Ok(())
}
fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() != 2 {
        return Err(Error::Invalid(
            "usage: plot_sustained samples.jsonl chart.svg".into(),
        ));
    }
    let rows = std::io::BufReader::new(std::fs::File::open(&args[0])?)
        .lines()
        .map(|line| Ok(serde_json::from_str::<Value>(&line?)?))
        .collect::<Result<Vec<_>>>()?;
    let blue = RGBColor(37, 99, 235);
    let orange = RGBColor(217, 90, 20);
    let gray = RGBColor(100, 116, 139);
    let mut offered = vec![];
    let mut acked = vec![];
    let mut debt = vec![];
    let mut age = vec![];
    let mut store = vec![];
    let mut journal = vec![];
    let mut selection = vec![];
    let mut previous = (0.0, 0.0, 0.0, 0.0, 0.0, 0.0);
    for row in &rows {
        let t = value(row, "/sample/seconds")?;
        let o = value(row, "/sample/offered")?;
        let a = value(row, "/sample/acked")?;
        let s = value(row, "/native/store_cas_batch/total_nanos")? / 1e9;
        let j = value(row, "/native/journal_append_batch/total_nanos")? / 1e9;
        let q = value(row, "/phases/selection/total_seconds")?;
        let dt = (t - previous.0).max(1e-6);
        offered.push((t, (o - previous.1) / dt));
        acked.push((t, (a - previous.2) / dt));
        store.push((t, (s - previous.3) * 100.0 / dt));
        journal.push((t, (j - previous.4) * 100.0 / dt));
        selection.push((t, (q - previous.5) * 100.0 / dt));
        debt.push((t, value(row, "/sample/debt/missing_versions")?));
        age.push((t, value(row, "/sample/debt/oldest_dirty_seconds")?));
        previous = (t, o, a, s, j, q);
    }
    let seconds = previous.0.ceil();
    let root = SVGBackend::new(&args[1], (1280, 1000)).into_drawing_area();
    root.fill(&WHITE).map_err(error)?;
    root.draw(&Text::new(
        "Mixed Price / Variant / Product sustained load",
        (30, 35),
        ("sans-serif", 27).into_font(),
    ))
    .map_err(error)?;
    root.draw(&Text::new("Four sequential workers; zero simulated processing delay; 32 entities per task; one-second samples",(30,64),("sans-serif",17).into_font().color(&gray))).map_err(error)?;
    let (_, body) = root.split_vertically(85);
    let (body, footer) = body.split_vertically(865);
    let p = body.split_evenly((2, 2));
    panel(
        &p[0],
        "A. Arrival and acknowledgement rate",
        "Changes per second",
        seconds,
        &[("Offered", gray, offered), ("Acknowledged", blue, acked)],
    )?;
    panel(
        &p[1],
        "B. Oldest unpublished change",
        "Seconds",
        seconds,
        &[("Oldest dirty output", orange, age)],
    )?;
    panel(
        &p[2],
        "C. Publication debt",
        "Unpublished source-version steps",
        seconds,
        &[("Version debt", orange, debt)],
    )?;
    panel(
        &p[3],
        "D. Occupied backend/selection call time",
        "Percent of sampling interval",
        seconds,
        &[
            ("SQLite write call", blue, store),
            ("Journal append call", orange, journal),
            ("Task selection call", gray, selection),
        ],
    )?;
    footer.draw(&Text::new("Durations include awaited queues/I/O and overlap; they are not CPU percentages. Completion-based samples can slightly exceed 100%.",(30,26),("sans-serif",14).into_font().color(&gray))).map_err(error)?;
    root.present().map_err(error)
}
