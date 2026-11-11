//! Plot fixed-worker coordinator sweeps with per-setting ranges and medians.
use plotters::{coord::Shift, prelude::*};
use ripple_views::{Error, Result};
use serde_json::Value;
use std::{collections::BTreeMap, io::BufRead};

type Area<'a> = DrawingArea<SVGBackend<'a>, Shift>;
const BLUE: RGBColor = RGBColor(37, 99, 235);
const GRAY: RGBColor = RGBColor(100, 116, 139);

fn plotting(error: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("plotting: {error}"))
}
fn number(row: &Value, path: &str) -> Result<f64> {
    row.pointer(path)
        .and_then(Value::as_f64)
        .ok_or_else(|| Error::Invalid(format!("missing {path}")))
}
fn median(values: &[f64]) -> f64 {
    let middle = values.len() / 2;
    if values.len().is_multiple_of(2) {
        (values[middle - 1] + values[middle]) / 2.0
    } else {
        values[middle]
    }
}
fn measure(row: &Value, metric: &str) -> Result<f64> {
    match metric {
        "delay" => Ok(number(row, "/execution/result_wait/mean_ms")?
            + number(row, "/execution/result_apply/mean_ms")?),
        path => number(row, path),
    }
}
fn panel(
    area: &Area<'_>,
    rows: &[Value],
    backend: &str,
    metric: &str,
    title: &str,
    y_label: &str,
) -> Result<()> {
    let mut groups = BTreeMap::<u64, Vec<f64>>::new();
    for row in rows.iter().filter(|row| row["backend"] == backend) {
        let key = if row["coordinator_mode"] == "sequential" {
            0
        } else {
            row["coordination_parallelism"]
                .as_u64()
                .ok_or_else(|| Error::Invalid("missing operation limit".into()))?
        };
        groups.entry(key).or_default().push(measure(row, metric)?);
    }
    if groups.is_empty() {
        return Err(Error::Invalid(format!("no samples for {backend}")));
    }
    for values in groups.values_mut() {
        values.sort_by(f64::total_cmp);
    }
    let y_max = groups.values().flatten().copied().fold(0.0, f64::max) * 1.15;
    let mut chart = ChartBuilder::on(area)
        .caption(title, ("sans-serif", 21))
        .margin(16)
        .x_label_area_size(48)
        .y_label_area_size(65)
        .build_cartesian_2d(-0.12_f64..5.15_f64, 0.0_f64..y_max.max(1.0))
        .map_err(plotting)?;
    chart
        .configure_mesh()
        .x_desc("Coordinator operation limit (16 workers fixed)")
        .y_desc(y_label)
        .x_labels(6)
        .x_label_formatter(&|value| {
            if (*value - value.round()).abs() < 0.01 && *value >= 0.0 && *value <= 5.0 {
                format!("{}", 1_u64 << *value as u32)
            } else {
                String::new()
            }
        })
        .label_style(("sans-serif", 14))
        .axis_desc_style(("sans-serif", 14))
        .disable_x_mesh()
        .light_line_style(RGBColor(235, 239, 244))
        .draw()
        .map_err(plotting)?;
    if let Some(values) = groups.get(&0) {
        let baseline = median(values);
        chart
            .draw_series(LineSeries::new(
                vec![(0.0, baseline), (5.0, baseline)],
                GRAY.stroke_width(2),
            ))
            .map_err(plotting)?
            .label("Previous sequential design (median)")
            .legend(|(x, y)| PathElement::new(vec![(x, y), (x + 24, y)], GRAY.stroke_width(2)));
    }
    let points = groups
        .iter()
        .filter(|(limit, _)| **limit > 0)
        .map(|(limit, values)| ((*limit as f64).log2(), median(values)))
        .collect::<Vec<_>>();
    chart
        .draw_series(LineSeries::new(points.clone(), BLUE.stroke_width(3)))
        .map_err(plotting)?
        .label("Concurrent actor (median; bars: min-max)")
        .legend(|(x, y)| PathElement::new(vec![(x, y), (x + 24, y)], BLUE.stroke_width(3)));
    for (limit, values) in groups.iter().filter(|(limit, _)| **limit > 0) {
        let x = (*limit as f64).log2();
        let low = values[0];
        let high = values[values.len() - 1];
        chart
            .draw_series([
                PathElement::new(vec![(x, low), (x, high)], BLUE.stroke_width(2)),
                PathElement::new(vec![(x - 0.06, low), (x + 0.06, low)], BLUE.stroke_width(2)),
                PathElement::new(
                    vec![(x - 0.06, high), (x + 0.06, high)],
                    BLUE.stroke_width(2),
                ),
            ])
            .map_err(plotting)?;
    }
    chart
        .draw_series(
            points
                .into_iter()
                .map(|point| Circle::new(point, 4, BLUE.filled())),
        )
        .map_err(plotting)?;
    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .background_style(WHITE.mix(0.9))
        .border_style(RGBColor(220, 225, 232))
        .label_font(("sans-serif", 12))
        .draw()
        .map_err(plotting)?;
    Ok(())
}
fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() != 2 {
        return Err(Error::Invalid(
            "usage: plot_coordinator_sweep <results.jsonl> <output.svg>".into(),
        ));
    }
    let rows = std::io::BufReader::new(std::fs::File::open(&args[0])?)
        .lines()
        .filter_map(|line| match line {
            Ok(line) if line.trim().is_empty() => None,
            other => Some(other),
        })
        .map(|line| Ok(serde_json::from_str::<Value>(&line?)?))
        .collect::<Result<Vec<_>>>()?;
    let root = SVGBackend::new(&args[1], (1280, 1000)).into_drawing_area();
    root.fill(&WHITE).map_err(plotting)?;
    root.draw(&Text::new(
        "Does more coordinator concurrency help?",
        (30, 34),
        ("sans-serif", 28).into_font(),
    ))
    .map_err(plotting)?;
    root.draw(&Text::new(
        "64 products / 256 tasks; 16 workers; 10 ms callback delay; five repetitions per setting",
        (30, 62),
        ("sans-serif", 17).into_font().color(&GRAY),
    ))
    .map_err(plotting)?;
    let (_, body) = root.split_vertically(84);
    let (body, footer) = body.split_vertically(866);
    let panels = body.split_evenly((2, 2));
    panel(
        &panels[0],
        &rows,
        "sqlite-file+journal-file",
        "/execution/completed_tasks_per_second",
        "A. Durable throughput (higher is better)",
        "Completed tasks / second",
    )?;
    panel(
        &panels[1],
        &rows,
        "sqlite-file+journal-file",
        "delay",
        "B. Durable result delay (lower is better)",
        "Worker return through acceptance (mean ms)",
    )?;
    panel(
        &panels[2],
        &rows,
        "sqlite-file+journal-file",
        "/write_metrics/journal_append_syncs",
        "C. Durable journal work",
        "Append sync calls per run",
    )?;
    panel(
        &panels[3],
        &rows,
        "sqlite-memory+journal-memory",
        "/execution/completed_tasks_per_second",
        "D. Memory throughput control",
        "Completed tasks / second",
    )?;
    footer.draw(&Text::new("Ranges show observed min-max, not confidence intervals. At limit 32, available work is bounded by 16 worker slots.",(30,25),("sans-serif",15).into_font().color(&GRAY))).map_err(plotting)?;
    root.present().map_err(plotting)
}
