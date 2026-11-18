//! Reproducible SVG plots from the recorded benchmark JSONL files.
use plotters::{coord::Shift, prelude::*};
use ripple_views::{Error, Result};
use serde_json::Value;
use std::{collections::BTreeMap, io::BufRead};

const BLUE: RGBColor = RGBColor(37, 99, 235);
const ORANGE: RGBColor = RGBColor(217, 90, 20);
const GRAY: RGBColor = RGBColor(100, 116, 139);

type Samples = BTreeMap<(String, u64), Vec<Value>>;
type Panel<'a> = DrawingArea<SVGBackend<'a>, Shift>;
type PlotSeries<'a> = (&'a str, RGBColor, Vec<(f64, f64)>);

fn read(path: &str) -> Result<Samples> {
    let mut rows = Samples::new();
    for line in std::io::BufReader::new(std::fs::File::open(path)?).lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let row: Value = serde_json::from_str(&line)?;
        let backend = row["backend"]
            .as_str()
            .ok_or_else(|| Error::Invalid("missing backend".into()))?
            .to_owned();
        let workers = row["parallelism"]
            .as_u64()
            .ok_or_else(|| Error::Invalid("missing parallelism".into()))?;
        rows.entry((backend, workers)).or_default().push(row);
    }
    Ok(rows)
}

fn points(rows: &Samples, backend: &str, metric: &str, scale: f64) -> Result<Vec<(f64, f64)>> {
    rows.iter()
        .filter(|((name, _), _)| name == backend)
        .map(|((_, workers), samples)| {
            let mut values = samples
                .iter()
                .map(|row| {
                    row.pointer(metric)
                        .and_then(Value::as_f64)
                        .ok_or_else(|| Error::Invalid(format!("missing metric {metric}")))
                })
                .collect::<Result<Vec<_>>>()?;
            values.sort_by(f64::total_cmp);
            let middle = values.len() / 2;
            let median = if values.len().is_multiple_of(2) {
                (values[middle - 1] + values[middle]) / 2.0
            } else {
                values[middle]
            };
            // Evenly space doubling worker capacities while keeping labels explicit.
            Ok(((*workers as f64).log2(), median * scale))
        })
        .collect()
}

fn panel(
    area: &Panel<'_>,
    title: &str,
    y_label: &str,
    y_max: f64,
    legend: SeriesLabelPosition,
    series: &[PlotSeries<'_>],
) -> Result<()> {
    let plotting_error = |error| Error::Invalid(format!("plotting: {error}"));
    let mut chart = ChartBuilder::on(area)
        .caption(title, ("sans-serif", 23))
        .margin(20)
        .x_label_area_size(44)
        .y_label_area_size(65)
        .build_cartesian_2d(-0.1_f64..4.15_f64, 0.0_f64..y_max)
        .map_err(plotting_error)?;
    chart
        .configure_mesh()
        .x_desc("Worker capacity (doubling)")
        .y_desc(y_label)
        .x_labels(5)
        .y_labels(6)
        .disable_x_mesh()
        .label_style(("sans-serif", 16))
        .axis_desc_style(("sans-serif", 17))
        .x_label_formatter(&|value| {
            if (*value - value.round()).abs() < 0.01 && *value >= 0.0 && *value <= 4.0 {
                format!("{}", 1_u64 << *value as u32)
            } else {
                String::new()
            }
        })
        .light_line_style(WHITE)
        .bold_line_style(RGBColor(232, 236, 242))
        .draw()
        .map_err(plotting_error)?;
    for (label, color, points) in series {
        let color = *color;
        chart
            .draw_series(LineSeries::new(
                points.iter().copied(),
                color.stroke_width(3),
            ))
            .map_err(plotting_error)?
            .label(*label)
            .legend(move |(x, y)| {
                PathElement::new(vec![(x, y), (x + 22, y)], color.stroke_width(3))
            });
        chart
            .draw_series(
                points
                    .iter()
                    .map(|point| Circle::new(*point, 5, color.filled())),
            )
            .map_err(plotting_error)?;
    }
    chart
        .configure_series_labels()
        .position(legend)
        .background_style(WHITE.mix(0.92))
        .border_style(RGBColor(220, 225, 232))
        .label_font(("sans-serif", 15))
        .draw()
        .map_err(plotting_error)?;
    Ok(())
}

fn main() -> Result<()> {
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    if arguments.len() != 3 {
        return Err(Error::Invalid(
            "usage: plot_benchmark <10ms-sweep.jsonl> <zero-delay.jsonl> <output.svg>".into(),
        ));
    }
    let sweep = read(&arguments[0])?;
    let control = read(&arguments[1])?;
    let root = SVGBackend::new(&arguments[2], (1280, 980)).into_drawing_area();
    root.fill(&WHITE)
        .map_err(|error| Error::Invalid(error.to_string()))?;
    root.draw(&Text::new(
        "More workers help until coordination is saturated",
        (32, 36),
        ("sans-serif", 29).into_font().color(&RGBColor(15, 23, 42)),
    ))
    .map_err(|error| Error::Invalid(error.to_string()))?;
    root.draw(&Text::new("64 products / 256 tasks per run; 10 ms configured worker delay; median of 2 repetitions (control: 1)", (32, 65), ("sans-serif", 18).into_font().color(&GRAY)))
        .map_err(|error| Error::Invalid(error.to_string()))?;
    let (_, body) = root.split_vertically(90);
    let (body, footer) = body.split_vertically(835);
    let panels = body.split_evenly((2, 2));
    let file = "sqlite-file+journal-file";
    let memory = "sqlite-memory+journal-memory";
    panel(
        &panels[0],
        "A. Durable files: throughput plateaus at 2 workers",
        "Completed tasks / second",
        60.0,
        SeriesLabelPosition::LowerRight,
        &[
            (
                "10 ms worker delay",
                BLUE,
                points(&sweep, file, "/execution/completed_tasks_per_second", 1.0)?,
            ),
            (
                "Zero-delay control",
                GRAY,
                points(&control, file, "/execution/completed_tasks_per_second", 1.0)?,
            ),
        ],
    )?;
    panel(
        &panels[1],
        "B. Memory: concurrency remains useful longer",
        "Completed tasks / second",
        1000.0,
        SeriesLabelPosition::LowerRight,
        &[
            (
                "10 ms worker delay",
                BLUE,
                points(&sweep, memory, "/execution/completed_tasks_per_second", 1.0)?,
            ),
            (
                "Zero-delay control",
                GRAY,
                points(
                    &control,
                    memory,
                    "/execution/completed_tasks_per_second",
                    1.0,
                )?,
            ),
        ],
    )?;
    panel(
        &panels[2],
        "C. Durable files: finished results queue up",
        "Mean time per invocation (ms)",
        310.0,
        SeriesLabelPosition::UpperLeft,
        &[
            (
                "Waiting for result acceptance",
                ORANGE,
                points(&sweep, file, "/execution/result_wait/mean_ms", 1.0)?,
            ),
            (
                "Worker execution",
                BLUE,
                points(&sweep, file, "/execution/worker_execution/mean_ms", 1.0)?,
            ),
        ],
    )?;
    panel(
        &panels[3],
        "D. Coordinator occupancy explains the plateau",
        "Coordinator occupied (% of wall time)",
        105.0,
        SeriesLabelPosition::LowerRight,
        &[
            (
                "Durable files",
                ORANGE,
                points(&sweep, file, "/execution/coordinator_occupancy", 100.0)?,
            ),
            (
                "Memory profile",
                BLUE,
                points(&sweep, memory, "/execution/coordinator_occupancy", 100.0)?,
            ),
        ],
    )?;
    footer.draw(&Text::new("Occupancy includes backend I/O waits; it is not CPU utilization. Panels A and B use different vertical scales.", (32, 15), ("sans-serif", 16).into_font().color(&GRAY)))
        .map_err(|error| Error::Invalid(error.to_string()))?;
    footer.draw(&Text::new("Bounded preload-and-drain workload on this machine; these measurements are not a production capacity guarantee.", (32, 38), ("sans-serif", 16).into_font().color(&GRAY)))
        .map_err(|error| Error::Invalid(error.to_string()))?;
    root.present()
        .map_err(|error| Error::Invalid(error.to_string()))?;
    Ok(())
}
