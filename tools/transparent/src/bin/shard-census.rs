//! Measures what shard boundaries a journal actually produces.
//!
//! The seal thresholds are schema: once a shard set is published under them,
//! changing them re-partitions the chain. So they should be chosen from the
//! journal rather than from an estimate, which is what this reports.
//!
//! Two things are printed. First the journal's own shape — how density varies
//! across the chain — because that is what decides whether content sealing is
//! worth its complexity at all. Then, for each candidate policy, the shard
//! boundaries it yields and how full those shards get.
//!
//! Read-only by default: it opens the journal, streams it, and writes nothing.
//! The one exception is `--shard-matches`, which spills sorted runs to a
//! directory the caller names and removes them when it has merged them.

use zakura_pir_protocol::transparent::native as transparent_native;
use zakura_pir_publisher::transparent as transparent_shard;
use zakura_pir_publisher::transparent::filter as transparent_filter;

use clap::Parser;
use std::collections::HashSet;
use std::path::PathBuf;
#[path = "../shard_matches.rs"]
mod shard_matches;
use shard_matches::MatchCounter;
use transparent_shard::layout::{
    by_name as geometry_by_name, Geometry, PAGE_ROW_BYTES, PAGE_ROW_HEADER_BYTES,
};
use transparent_shard::seal::{
    ChoiceMeasure, DecoupledPolicy, DisplacementSealer, Limit, PageBasis, SealPolicy, SealReason,
    SealedDirectory, SealedShard, Sealer,
};
use transparent_shared::journal::events::EventStore;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Parser)]
#[command(
    name = "shard-census",
    about = "Report the shard boundaries a transparent event journal produces"
)]
struct Cli {
    #[arg(long, default_value = "./transparent-event-data")]
    data_dir: PathBuf,
    /// Candidate policies, as `scripts_target:scripts_cap,pages_target:pages_cap`.
    ///
    /// Repeatable. With none given, a default sweep around the geometry the
    /// mainnet study measured is used.
    #[arg(long = "policy")]
    policies: Vec<String>,
    /// Blocks per bucket in the density profile.
    #[arg(long, default_value_t = 4_096)]
    density_bucket: u64,
    /// Close shards on a row per fragment, as the layout did before short
    /// histories shared rows.
    ///
    /// The default is what the builder emits. This reports what the same
    /// journal would have cost unpacked, so the two can be compared over one
    /// input; a set must not be built this way, because the table would then be
    /// sized for more than the builder writes.
    #[arg(long)]
    unpacked: bool,
    /// Page rows per segment to score against, when trying a table size other
    /// than the one compiled in.
    ///
    /// Reporting only: it changes the segment and pinned-byte arithmetic, not
    /// what is built. Pair it with a policy whose page-row capacity is at most
    /// this, so ordinary accumulation seals before it would need a second
    /// segment — segments are for the indivisible block that cannot fit, not
    /// for routine capacity, because a wallet must query every one of them.
    #[arg(long)]
    page_rows_per_segment: Option<u64>,
    /// Directory rows per segment to score against.
    ///
    /// Row counts must be multiples of 2,048 and at least that large. More rows
    /// increase directory byte capacity and the selection-query upload.
    #[arg(long)]
    directory_rows_per_segment: Option<u64>,
    /// Directory row bytes to score against.
    ///
    /// The scheme charges whole 4,096-byte instances; doubling width doubles
    /// responses and setup. The source codec still publishes only 4,096 bytes.
    #[arg(long)]
    directory_row_bytes: Option<usize>,
    /// Events carried inline in a directory entry, to score against.
    ///
    /// The allowance changes directory byte demand, the paged prefix and
    /// shard boundaries. Only the compiled allowance is publishable.
    #[arg(long)]
    inline_events: Option<u32>,
    /// Run the real two-choice placer over each shard's scripts.
    ///
    /// Off by default because it costs a sort and placement pass per shard.
    /// Enabling it replaces the byte-density lower bound with actual placement
    /// and reports maximum occupied bytes per row.
    #[arg(long)]
    placement: bool,
    /// Build each shard's single-lookup choice table from its real placement.
    ///
    /// Implies `--placement`. Reports the table's encoded size, bits per
    /// script, seed retries and build time per shard, which is what a wallet
    /// downloads per matched shard to send one directory query instead of two.
    #[arg(long)]
    single_lookup: bool,
    /// Seal on short histories' packed rows only, as if long histories lived
    /// in a separate bulk table that does not decide boundaries.
    ///
    /// Scores the bulk-isolation design; no builder lays tables out this way.
    /// Reports the bulk rows each shard would need alongside.
    #[arg(long, conflicts_with = "unpacked")]
    bulk_long: bool,
    /// Count how many shards each exact script appears in, spilling sorted runs
    /// under this directory.
    ///
    /// The one thing this tool writes, which is why it takes a path rather than
    /// choosing one. A script active in `g` shards costs `2 * g` directory
    /// queries to restore, so this is what turns a boundary policy into a
    /// wallet's bill — and it cannot be derived from the occupancy counts,
    /// which say what a shard holds rather than how many shards hold a script.
    /// Disk is proportional to script-shard occurrences; the runs are removed
    /// when the merge completes.
    #[arg(long, value_name = "DIR")]
    shard_matches: Option<PathBuf>,

    /// Emit one TSV row per sealed shard, for the first policy only.
    ///
    /// The summary below says how many shards each limit closed, but not where
    /// they are. Whether pages or scripts bind is not uniform along the chain —
    /// the early chain is dense and heavily reused, so a shard fills with page
    /// rows long before it runs out of directory slots, and that ratio moves as
    /// reuse falls. A geometry chosen on the aggregate is chosen on a mixture.
    ///
    /// Columns: shard_id, start_height, end_height, blocks, scripts, page_rows,
    /// fragments, events, reason. Written to stdout, so the run's log carries
    /// it and no path has to be agreed.
    #[arg(long, default_value_t = false)]
    per_shard: bool,
    /// Registry geometry to score against, before any override below.
    ///
    /// The baseline every reported figure is relative to. The individual
    /// overrides still apply on top, so a sweep can hold a registry shape and
    /// vary one dimension of it.
    #[arg(long, default_value = "decoupled-2k-8k")]
    geometry: String,
    /// First height to census, inclusive. Defaults to the journal's first.
    ///
    /// Bounded runs are how a two-tier candidate is scored: the archive tier
    /// over the early chain and the recent tier over the last six months are
    /// different questions, and censusing the whole journal at one geometry
    /// answers neither.
    #[arg(long)]
    start_height: Option<u64>,
    /// Shard id the first sealed shard takes. Defaults to 0.
    ///
    /// Placement salts every candidate row with the shard id, so a bounded run
    /// that should reproduce published shards — the recent tier started from
    /// its cutoff, say — must number them as the publisher did. Single-tier
    /// runs only; a two-tier run continues the archive tier's ids.
    #[arg(long)]
    first_shard_id: Option<u64>,
    /// Last height to census, inclusive. Defaults to the journal's last.
    ///
    /// Inclusive at both ends, matching the journal's own `covered_through`.
    /// An off-by-one here is a boundary that moves, and a boundary that moves
    /// re-shards the chain.
    #[arg(long)]
    end_height: Option<u64>,
    /// Geometry for history before `--recent-from`, which turns the census
    /// into a two-tier one.
    ///
    /// The run then reproduces the publisher exactly: the archive sealer is
    /// closed at the boundary, the recent sealer resumes with the next shard
    /// id, each tier seals at its own derived policy, and one match counter
    /// spans both so a script's cost is summed across tiers before any
    /// percentile is taken. Policy sweeps and geometry overrides do not apply;
    /// this mode scores the set that would be published.
    #[arg(long)]
    archive_geometry: Option<String>,
    /// First height of the recent tier. Needs `--archive-geometry`.
    #[arg(long)]
    recent_from: Option<u64>,
    /// A published `shards.json` to compare the predicted boundaries with.
    ///
    /// Every shard's id, range, geometry, script count and page rows must
    /// agree with what the census sealed; a disagreement is reported and fails
    /// the run, because it means the census is not describing the published
    /// set.
    #[arg(long)]
    compare_map: Option<PathBuf>,

    /// Score the decoupled layout: directory shards sized by
    /// `--directory-rows`, each holding up to `--max-page-children` page
    /// shards of `--page-rows` rows that seal on page rows alone.
    ///
    /// Single tier, one layout per run. Reports directory and page-shard
    /// seal reasons, fill, chain lengths and pinned bytes, and with
    /// `--sample` every sampled script's chain per directory shard.
    #[arg(long, requires_all = ["directory_rows", "page_rows"], conflicts_with_all = ["archive_geometry", "unpacked", "bulk_long"])]
    decoupled: bool,
    /// Directory rows of a decoupled directory shard.
    #[arg(long)]
    directory_rows: Option<u64>,
    /// Page rows of each decoupled page shard.
    #[arg(long)]
    page_rows: Option<u64>,
    /// Page shards one decoupled directory shard may hold.
    #[arg(long, default_value_t = transparent_shard::seal::MAX_PAGE_CHILDREN)]
    max_page_children: u32,
    /// Page entry header bytes in the decoupled layout. 40 carries the chain
    /// fields; 34 prices the same content without them.
    #[arg(long, default_value_t = transparent_shard::layout::PAGE_ENTRY_HEADER_BYTES)]
    page_entry_header: usize,
    /// A workload sample (`sample.json`): print each sampled script's per-shard
    /// page cost, for the first policy only, as `sample` rows.
    #[arg(long)]
    sample: Option<PathBuf>,
}

/// Bytes one private row query uploads at this table shape.
///
/// The same formula the server bounds a request with, so a projection here and
/// a measurement there cannot drift: the binding and the native `K_g` packing
/// key, which the row count does not move, plus the 8-bit profile's 28-bit
/// dithered selection a wallet sends, which it does. Response and published setup follow
/// the row *width* instead and so are equal across every candidate compared
/// here, which is why only the query is priced.
fn query_bytes(rows: u64, row_bytes: usize) -> u64 {
    let native = transparent_native::profile_for("directory");
    assert!(
        row_bytes.is_multiple_of(native.instance_bytes()),
        "a validated geometry has whole instances"
    );
    (8 + native.request_len_bits(rows as usize, native.primary_bits())) as u64
}

fn parse_limit(text: &str) -> Result<Limit, BoxError> {
    let (target, capacity) = text
        .split_once(':')
        .ok_or_else(|| format!("limit {text:?} is not target:capacity"))?;
    Ok(Limit::new(target.parse()?, capacity.parse()?)?)
}

fn parse_policy(text: &str) -> Result<SealPolicy, BoxError> {
    let parts: Vec<&str> = text.split(',').collect();
    if parts.len() != 2 {
        return Err(format!("policy {text:?} needs two comma-separated limits").into());
    }
    Ok(SealPolicy {
        scripts: parse_limit(parts[0])?,
        page_rows: parse_limit(parts[1])?,
    })
}

/// Candidate policies for the geometry being scored.
///
/// Derived from the geometry rather than written down, because a sweep that
/// held the page limit at the compiled 8,192 while scoring a 65,536-row table
/// would seal every shard on page rows and report it as a script-limit result.
/// That is the specific way a geometry sweep lies: the numbers come out, they
/// are just about a different table than the one named.
///
/// The first entry is the policy the publisher would actually use at this
/// geometry, so `--per-shard` reports the boundaries that would really be
/// published. The rest sweep the script target below it at the same page limit,
/// which is what isolates the script limit as the thing being varied. At the
/// compiled geometry the sweep is the same 4k/8k/12k/16k/24k it always was.
fn default_policies(geometry: &Geometry) -> Vec<(String, SealPolicy)> {
    let derived = SealPolicy::for_geometry(geometry);
    let capacity = geometry.directory_capacity();
    let mut policies = vec![(format!("{} derived", geometry.name), derived)];
    // Twenty-eighths of directory capacity: at the v7 layout's 114,688
    // scripts these were exactly the absolute targets the archived censuses
    // used (4,096 to 24,576). Later slot counts move them with capacity.
    for numerator in [1u64, 2, 3, 4, 6] {
        let scripts = capacity * numerator / 28;
        if scripts == 0 || scripts >= derived.scripts.target {
            continue;
        }
        policies.push((
            format!("scripts {scripts}"),
            SealPolicy {
                scripts: Limit::new(scripts, (scripts * 2).min(capacity)).expect("valid"),
                page_rows: derived.page_rows,
            },
        ));
    }
    policies
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let index = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[index.saturating_sub(1).min(sorted.len() - 1)]
}

fn describe(label: &str, values: &mut [u64]) {
    values.sort_unstable();
    let sum: u64 = values.iter().sum();
    println!(
        "  {label:<14} min {:>8}  p50 {:>8}  p95 {:>8}  max {:>8}  mean {:>8}",
        values.first().copied().unwrap_or(0),
        percentile(values, 50.0),
        percentile(values, 95.0),
        values.last().copied().unwrap_or(0),
        if values.is_empty() {
            0
        } else {
            sum / values.len() as u64
        }
    );
}

/// How much of what a shard stores is real data.
///
/// Nothing else in the pipeline reports this. Every other check asserts the
/// opposite property — that a table is the same size whatever it holds, which
/// is what keeps a response from leaking its contents — so the cost of that
/// padding is invisible unless it is measured here.
///
/// Three separate ratios, because they fail independently and the fix differs:
/// how many rows of a pinned table are used at all, how full each used row is,
/// and the two together against the bytes actually stored.
// A byte-density lower bound unless the real placer was requested. Variable
// entries cannot be modelled by a fixed number of directory slots.
fn directory_segments(shard: &SealedShard, geometry: &Geometry) -> u64 {
    shard.placement.map_or_else(
        || {
            let payload = geometry.directory_row_bytes as u64 - 4;
            u64::from(transparent_shard::layout::segments_for(
                shard.occupancy.directory_bytes.div_ceil(payload),
                geometry.directory_rows,
            ))
        },
        |p| u64::from(p.segments),
    )
}

fn utilisation(shards: &[SealedShard], geometry: &Geometry) {
    if shards.is_empty() {
        return;
    }
    let n = shards.len() as u64;
    let page_rows_per_segment = geometry.page_rows;
    let dir_rows_per_segment = geometry.directory_rows;
    let row_payload = geometry.directory_row_bytes as u64 - 4;

    let scripts: u64 = shards.iter().map(|s| s.occupancy.scripts).sum();
    let page_rows: u64 = shards.iter().map(|s| s.occupancy.fragments).sum();
    let paged: u64 = shards.iter().map(|s| s.occupancy.paged_events()).sum();

    // A shard takes as many segments as its content needs, so pinned bytes are
    // per shard rather than a constant.
    let mut dir_pinned = 0u64;
    let mut page_pinned = 0u64;
    let mut dir_segments = 0u64;
    let mut page_segments = 0u64;
    for shard in shards {
        let d = directory_segments(shard, geometry);
        let p = transparent_shard::layout::segments_for(
            shard.occupancy.fragments,
            page_rows_per_segment,
        ) as u64;
        dir_segments += d;
        page_segments += p;
        dir_pinned += d * geometry.directory_bytes_per_segment();
        page_pinned += p * geometry.page_bytes_per_segment();
    }
    let pinned = dir_pinned + page_pinned;

    // Live bytes: what a reader would actually get back if the padding were
    // stripped. Directory entries carry their inline events, so those are not
    // counted again as page content.
    let live = shards
        .iter()
        .map(|s| s.occupancy.directory_bytes)
        .sum::<u64>()
        + page_rows * transparent_shard::PAGE_ENTRY_HEADER_BYTES as u64
        + shards
            .iter()
            .map(|s| s.occupancy.demand.event_bytes())
            .sum::<u64>();

    let directory_bytes: u64 = shards.iter().map(|s| s.occupancy.directory_bytes).sum();
    let dir_fill =
        directory_bytes as f64 / (dir_segments * dir_rows_per_segment * row_payload) as f64;
    let page_row_use = page_rows as f64 / (page_segments * page_rows_per_segment) as f64;
    let page_fill = if page_rows == 0 {
        0.0
    } else {
        (page_rows * transparent_shard::PAGE_ENTRY_HEADER_BYTES as u64
            + shards
                .iter()
                .map(|s| s.occupancy.demand.event_bytes())
                .sum::<u64>()) as f64
            / (page_rows * transparent_shard::packing::ROW_PAYLOAD as u64) as f64
    };

    println!("  utilisation (directory segments use real placement when requested, otherwise a byte-density lower bound)");
    println!(
        "    directory   bytes {:>5.1}%  ({:.1} entries per allocated row, {} segments)",
        dir_fill * 100.0,
        scripts as f64 / (dir_segments * dir_rows_per_segment) as f64,
        dir_segments,
    );
    println!(
        "    pages       rows {:>5.1}%  bytes {:>5.1}%  ({:.1} events per fragment, {} segments)",
        page_row_use * 100.0,
        page_fill * 100.0,
        if page_rows == 0 {
            0.0
        } else {
            paged as f64 / page_rows as f64
        },
        page_segments,
    );
    println!(
        "    live bytes  {:.1} MB of {:.1} MB pinned = {:>5.2}%   ({:.1} MB per shard)",
        live as f64 / 1e6,
        pinned as f64 / 1e6,
        live as f64 / pinned as f64 * 100.0,
        pinned as f64 / n as f64 / 1e6,
    );
    // Split, because the two tables answer to different limits and a geometry
    // change moves bytes between them.
    println!(
        "    pinned split  directory {:.1} MB ({:>4.1}%), pages {:.1} MB ({:>4.1}%)",
        dir_pinned as f64 / 1e6,
        dir_pinned as f64 / pinned as f64 * 100.0,
        page_pinned as f64 / 1e6,
        page_pinned as f64 / pinned as f64 * 100.0,
    );
    placement(shards, geometry, dir_segments);
    single_lookup(shards);
}

/// What each shard's choice table costs, from its real placement.
///
/// Silent unless `--single-lookup` asked for it.
fn single_lookup(shards: &[SealedShard]) {
    let measured: Vec<(&SealedShard, &Result<ChoiceMeasure, String>)> = shards
        .iter()
        .filter_map(|shard| shard.choice.as_ref().map(|c| (shard, c)))
        .collect();
    if measured.is_empty() {
        return;
    }
    println!("  single lookup (choice table built from the real placement)");
    let mut failed = 0usize;
    let mut sizes: Vec<u64> = Vec::new();
    let mut retries = 0u32;
    let mut slowest = 0u64;
    for (shard, choice) in &measured {
        match choice {
            Ok(choice) => {
                println!(
                    "    choice\t{}\t{}\t{}\t{}\t{:.3}\t{}\t{}",
                    shard.shard_id,
                    if shard.reason.is_some() {
                        "sealed"
                    } else {
                        "tail"
                    },
                    choice.keys,
                    choice.bytes,
                    choice.bytes as f64 * 8.0 / f64::from(choice.keys.max(1)),
                    choice.seed,
                    choice.micros,
                );
                sizes.push(choice.bytes);
                retries += choice.seed;
                slowest = slowest.max(choice.micros);
            }
            Err(error) => {
                failed += 1;
                println!("    choice\t{}\tFAILED\t{error}", shard.shard_id);
            }
        }
    }
    sizes.sort_unstable();
    let total: u64 = sizes.iter().sum();
    println!(
        "    columns      shard_id, kind, scripts, bytes, bits_per_script, seed, build_micros"
    );
    println!(
        "    tables       {} built, {failed} failed, {retries} seed retries, slowest {slowest} us",
        sizes.len()
    );
    if !sizes.is_empty() {
        println!(
            "    bytes        total {total}, p50 {}, max {}",
            percentile(&sizes, 50.0),
            sizes[sizes.len() - 1]
        );
    }
}

/// What the real two-choice placer does with the same script sets.
///
/// Maximum occupied bytes and segment count under actual weighted placement.
/// Silent unless placement was requested. More segments increase every lookup's
/// setup, response bytes and server work for that shard.
fn placement(shards: &[SealedShard], geometry: &Geometry, modelled_segments: u64) {
    let placed: Vec<(&SealedShard, transparent_shard::build::Placement)> = shards
        .iter()
        .filter_map(|shard| shard.placement.map(|p| (shard, p)))
        .collect();
    if placed.is_empty() {
        return;
    }
    let row_payload = geometry.directory_row_bytes as u64 - 4;
    let real_segments: u64 = placed.iter().map(|(_, p)| p.segments as u64).sum();
    let stacked = placed.iter().filter(|(_, p)| p.segments > 1).count();

    // Row loads are what placement *settled* at, so a shard that overflowed and
    // took another segment reports its load over the larger row space — a low
    // number there means it stacked, not that it had room. Headroom is
    // therefore read only off the shards that fit one segment, and the stacked
    // count is what says whether that population is the whole set.
    let mut loads: Vec<u64> = placed
        .iter()
        .filter(|(_, p)| p.segments == 1)
        .map(|(_, p)| p.max_row_bytes)
        .collect();
    loads.sort_unstable();
    let (worst, worst_shard) = placed
        .iter()
        .filter(|(_, p)| p.segments == 1)
        .map(|(shard, p)| (p.max_row_bytes, shard.shard_id))
        .max()
        .unwrap_or((0, 0));

    println!("  placement (the byte-weighted two-choice placer)");
    println!(
        "    segments     {real_segments} placed against {modelled_segments} modelled; \
{stacked} of {} shards need more than one",
        placed.len()
    );
    if loads.is_empty() {
        println!("    fullest row  no shard placed in one segment");
    } else {
        println!(
            "    fullest row  {worst} of {row_payload} bytes in shard {worst_shard}, p50 {}, p95 {} \
(over the {} shards that fit one segment)",
            percentile(&loads, 50.0),
            percentile(&loads, 95.0),
            loads.len(),
        );
    }
    if stacked > 0 {
        println!(
            "    this script target has no placement headroom: {stacked} shards overflowed a \
directory segment, and each added segment doubles the directory query and setup cost of every \
wallet that touches that shard"
        );
    } else if worst + transparent_shard::records::MAX_DIRECTORY_ENTRY_BYTES as u64 > row_payload {
        println!(
            "    the fullest row cannot accept a maximum-size entry directly; further placement may need relocation"
        );
    }
}

/// What the same content would cost with short histories packed into shared rows.
///
/// Exact compact page demand over these boundaries, using the builder's
/// packing rule. Directory segments use measured placement when requested,
/// otherwise a byte-density lower bound. No native table is materialized here.
fn projection(shards: &[SealedShard], policy: &SealPolicy, geometry: &Geometry, basis: PageBasis) {
    if shards.is_empty() {
        return;
    }
    let per_row = PAGE_ROW_BYTES - PAGE_ROW_HEADER_BYTES;
    let page_rows_per_segment = geometry.page_rows;
    println!();
    match basis {
        PageBasis::Packed => {
            println!("  === Packed rows: what the builder lays out. The block above says what");
            println!("      the same content would cost with a row per fragment, which is what");
            println!("      the layout did before this. Row demand here comes from the packing");
            println!("      rule, and the builder asserts it emits exactly this many. ===");
        }
        PageBasis::Fragments => {
            println!("  === Packed rows, carried alongside boundaries chosen by the unpacked");
            println!("      figure. Not a set that could be published: the builder packs, so");
            println!("      these are not boundaries it would produce. ===");
        }
        PageBasis::PackedOrdinary => {
            println!("  === Boundaries chosen by short histories' packed rows alone; long");
            println!("      histories are counted as a separate bulk table. ===");
            let mut bulk: Vec<u64> = shards
                .iter()
                .map(|s| s.occupancy.demand.long_rows())
                .collect();
            let total: u64 = bulk.iter().sum();
            bulk.sort_unstable();
            println!(
                "  bulk_rows  total {total}, p50 {}, max {} per shard",
                percentile(&bulk, 50.0),
                bulk.last().copied().unwrap_or(0)
            );
        }
    }

    println!("  compact_classes (entry bytes, including header; rows before tail sharing)");
    let mut classes: std::collections::BTreeMap<usize, (u64, u64)> = Default::default();
    for shard in shards {
        for (bytes, count) in shard.occupancy.demand.classes() {
            let totals = classes.entry(bytes).or_default();
            totals.0 += count;
            totals.1 += count.div_ceil((4092 / bytes) as u64);
        }
    }
    for (bytes, (scripts, rows)) in classes {
        println!("    bytes {bytes:>4} scripts {scripts:>9} grouped rows {rows:>8}");
    }

    // Per shard, R against the unpacked figure that actually sealed it.
    let mut proj: Vec<u64> = shards
        .iter()
        .map(|s| s.occupancy.packed_page_rows)
        .collect();
    describe("proj_rows", &mut proj);
    let fragments: u64 = shards.iter().map(|s| s.occupancy.fragments).sum();
    let packed: u64 = shards.iter().map(|s| s.occupancy.packed_page_rows).sum();
    // The unpacked figure still counts scripts too long for a directory entry,
    // which the builder never pages and packing therefore never sees. Where
    // that count is nonzero the ratio flatters packing slightly.
    println!(
        "  proj_R {packed} rows against {fragments} unpacked fragments = {:.2}x fewer rows",
        if packed == 0 {
            0.0
        } else {
            fragments as f64 / packed as f64
        }
    );

    // The byte model under packing: one entry header per fragment, one row
    // header per used row, and the events themselves.
    let live = shards
        .iter()
        .map(|s| s.occupancy.directory_bytes)
        .sum::<u64>()
        + fragments * transparent_shard::PAGE_ENTRY_HEADER_BYTES as u64
        + packed * PAGE_ROW_HEADER_BYTES as u64
        + shards
            .iter()
            .map(|s| s.occupancy.demand.event_bytes())
            .sum::<u64>();
    let mut pinned = 0u64;
    let mut page_segments = 0u64;
    let mut dir_segments = 0u64;
    for shard in shards {
        let d = directory_segments(shard, geometry);
        let g = transparent_shard::layout::segments_for(
            shard.occupancy.packed_page_rows,
            page_rows_per_segment,
        ) as u64;
        dir_segments += d;
        page_segments += g;
        pinned +=
            d * geometry.directory_bytes_per_segment() + g * geometry.page_bytes_per_segment();
    }

    // Row fill is measured in bytes, not events. Once a row mixes classes,
    // a fixed event-slot fraction is no longer a measure of byte occupancy.
    let used_bytes: u64 = fragments * transparent_shard::PAGE_ENTRY_HEADER_BYTES as u64
        + shards
            .iter()
            .map(|s| s.occupancy.demand.event_bytes())
            .sum::<u64>();
    println!(
        "  proj_utilisation  page rows {:>5.1}%  row bytes {:>5.1}%  ({} page segments)",
        packed as f64 / (page_segments * page_rows_per_segment) as f64 * 100.0,
        if packed == 0 {
            0.0
        } else {
            used_bytes as f64 / (packed * per_row as u64) as f64 * 100.0
        },
        page_segments,
    );
    // Segments are for the indivisible block that cannot fit, not for routine
    // capacity. A wallet must query every segment of a generation, so an
    // n-segment generation multiplies its setup, responses and server work by
    // n for every lookup in it. A geometry that makes ordinary generations
    // stack is not cheaper, whatever it does to pinned bytes.
    let stacked = shards
        .iter()
        .filter(|s| {
            transparent_shard::layout::segments_for(
                s.occupancy.packed_page_rows,
                page_rows_per_segment,
            ) > 1
        })
        .count();
    println!(
        "  proj_segments  {dir_segments} directory, {page_segments} page, across {} shards; \
{stacked} generations need more than one page segment",
        shards.len()
    );
    println!(
        "  proj_live bytes  {:.1} MB of {:.1} MB pinned = {:>5.2}%   (fleet ~{:.2} GB)",
        live as f64 / 1e6,
        pinned as f64 / 1e6,
        live as f64 / pinned as f64 * 100.0,
        pinned as f64 / 1e9,
    );

    // Which limit would close a shard if R replaced the unpacked figure. This
    // is the question the projection exists to answer: if page rows stop
    // binding, the script limit binds instead and the page table becomes the
    // mostly-empty one.
    let would_reach_pages = shards
        .iter()
        .filter(|s| s.occupancy.packed_page_rows >= policy.page_rows.target)
        .count();
    let would_reach_scripts = shards
        .iter()
        .filter(|s| s.occupancy.scripts >= policy.scripts.target)
        .count();
    println!(
        "  proj_binding  {would_reach_pages} of {} shards would still reach the page-row target {}; \
{would_reach_scripts} reach the script target {}",
        shards.len(),
        policy.page_rows.target,
        policy.scripts.target,
    );
}

fn report(
    name: &str,
    shards: &[SealedShard],
    policy: &SealPolicy,
    geometry: &Geometry,
    basis: PageBasis,
    per_shard: bool,
) {
    let sealed: Vec<&SealedShard> = shards.iter().filter(|s| s.reason.is_some()).collect();
    println!("\n=== {name} ===");
    println!(
        "  shards {} ({} sealed, {} tail)",
        shards.len(),
        sealed.len(),
        shards.len() - sealed.len()
    );

    let mut by_reason: std::collections::BTreeMap<String, usize> = Default::default();
    for shard in &sealed {
        let key = match shard.reason {
            Some(SealReason::ReachedTarget(q)) => format!("target: {q}"),
            Some(SealReason::WouldExceedCapacity(q)) => format!("capacity: {q}"),
            // A single block past a capacity: this shard holds only that block
            // and needs more than one segment per table.
            Some(SealReason::BlockExceedsCapacity(q)) => format!("oversized block: {q}"),
            // A census sweeps one geometry at a time, so nothing here forces a
            // boundary; only the publisher's two-tier mode does.
            Some(SealReason::GeometryChanged) => "geometry change".to_string(),
            Some(other) => format!("{other:?}"),
            None => unreachable!(),
        };
        *by_reason.entry(key).or_default() += 1;
    }
    for (reason, count) in &by_reason {
        println!("  sealed by {reason:<24} {count}");
    }

    if per_shard {
        // Tab separated and prefixed, so the rows can be lifted out of a run's
        // log with a grep and fed to anything, without the surrounding report
        // needing a machine-readable format of its own.
        println!("  per_shard\tshard_id\tstart\tend\tblocks\tscripts\tpage_rows\tfragments\tevents\treason\tdirectory_bytes\tdirectory_segments\tpage_segments");
        for shard in &sealed {
            let reason = match shard.reason {
                Some(SealReason::ReachedTarget(q)) => format!("target:{q}"),
                Some(SealReason::WouldExceedCapacity(q)) => format!("capacity:{q}"),
                Some(SealReason::BlockExceedsCapacity(q)) => format!("oversized:{q}"),
                Some(SealReason::GeometryChanged) => "geometry-change".to_string(),
                Some(other) => format!("{other:?}"),
                None => unreachable!("sealed shards all carry a reason"),
            };
            println!(
                "  per_shard\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                shard.shard_id,
                shard.start_height,
                shard.end_height,
                shard.occupancy.blocks,
                shard.occupancy.scripts,
                shard.occupancy.page_rows,
                shard.occupancy.fragments,
                shard.occupancy.events,
                reason.replace(' ', "_"),
                shard.occupancy.directory_bytes,
                directory_segments(shard, geometry),
                transparent_shard::layout::segments_for(
                    shard.occupancy.packed_page_rows,
                    geometry.page_rows
                ),
            );
        }
        // The unsealed tail, on a line of its own so readers of `per_shard`
        // keep seeing sealed shards only.
        for shard in shards.iter().filter(|s| s.reason.is_none()) {
            println!(
                "  per_shard_tail\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\ttail\t{}\t{}\t{}",
                shard.shard_id,
                shard.start_height,
                shard.end_height,
                shard.occupancy.blocks,
                shard.occupancy.scripts,
                shard.occupancy.page_rows,
                shard.occupancy.fragments,
                shard.occupancy.events,
                shard.occupancy.directory_bytes,
                directory_segments(shard, geometry),
                transparent_shard::layout::segments_for(
                    shard.occupancy.packed_page_rows,
                    geometry.page_rows
                ),
            );
        }
        prices(geometry.directory_rows, geometry.page_rows);
    }

    describe(
        "blocks",
        &mut shards
            .iter()
            .map(|s| s.occupancy.blocks)
            .collect::<Vec<_>>(),
    );
    describe(
        "scripts",
        &mut shards
            .iter()
            .map(|s| s.occupancy.scripts)
            .collect::<Vec<_>>(),
    );
    describe(
        "fragments",
        &mut shards
            .iter()
            .map(|s| s.occupancy.fragments)
            .collect::<Vec<_>>(),
    );
    describe(
        "txids",
        &mut shards.iter().map(|s| s.occupancy.txids).collect::<Vec<_>>(),
    );
    describe(
        "events",
        &mut shards
            .iter()
            .map(|s| s.occupancy.events)
            .collect::<Vec<_>>(),
    );

    // Filter bytes at roughly (P+1)/8 = 2.5 bytes per element, which is what
    // the Golomb-Rice encoding costs at this profile's parameters. A wallet
    // downloads every one of these, so their sum is the unavoidable floor of a
    // restoration and the number the whole design is trying to keep small.
    let scripts: u64 = shards.iter().map(|s| s.occupancy.scripts).sum();
    let filter_bytes = scripts * 5 / 2;
    println!(
        "  all filters ~{:.2} MB across {} shards",
        filter_bytes as f64 / 1e6,
        shards.len()
    );

    utilisation(shards, geometry);
    projection(shards, policy, geometry, basis);

    // Plaintext table bytes, if every shard is padded to the capacity its
    // policy pins. This is what the service stores and what its PIR
    // preprocessing is built over.
    let max_scripts = shards
        .iter()
        .map(|s| s.occupancy.scripts)
        .max()
        .unwrap_or(0);
    let max_pages = shards
        .iter()
        .map(|s| s.occupancy.fragments)
        .max()
        .unwrap_or(0);
    let max_txids = shards.iter().map(|s| s.occupancy.txids).max().unwrap_or(0);
    println!("  observed maxima: scripts {max_scripts}, fragments {max_pages}, txids {max_txids}");
    let per_shard = geometry.directory_bytes_per_segment() + geometry.page_bytes_per_segment();
    println!(
        "  pinned plaintext per shard ~{:.0} MB, fleet ~{:.1} GB",
        per_shard as f64 / 1e6,
        (per_shard * shards.len() as u64) as f64 / 1e9
    );
}

fn main() -> Result<(), BoxError> {
    let cli = Cli::parse();
    // Read-only: `open` would set an incompatible journal aside, which for a
    // measurement tool means destroying the thing it was asked to measure.
    let store = EventStore::open_existing(&cli.data_dir)?;

    let Some(covered) = store.covered_through() else {
        return Err("the journal is empty".into());
    };
    let journal_first = store.start_height();
    let first = cli.start_height.unwrap_or(journal_first);
    let covered = cli.end_height.unwrap_or(covered);
    if first < journal_first || covered > store.covered_through().expect("non-empty") {
        return Err(format!(
            "requested {first}-{covered} is outside the journal's {journal_first}-{}",
            store.covered_through().expect("non-empty")
        )
        .into());
    }
    if first > covered {
        return Err(format!("requested range {first}-{covered} is empty").into());
    }

    // Provenance, printed before anything derived from it. An archived census
    // whose coverage is not on its face gets read as whatever the reader
    // assumes: the genesis-range runs under `evidence/transparent/baselines`
    // cover 9.4% of chain height and were taken for full-chain results in later
    // work. The anchor hash is what makes a run identifiable at all, since two
    // journals can cover the same heights on different branches.
    let anchor = store
        .block_at(covered)
        .ok_or_else(|| format!("height {covered} is missing from the journal"))?;
    println!(
        "journal: heights {journal_first}-{}, {} blocks, {} events",
        store.covered_through().expect("non-empty"),
        store.blocks_covered(),
        store.events_stored()
    );
    println!("genesis: {}", store.genesis_hash());
    println!(
        "census:  heights {first}-{covered} inclusive, anchor {}",
        anchor.block_hash.to_display_hex()
    );

    match (&cli.archive_geometry, cli.recent_from) {
        (Some(_), None) | (None, Some(_)) => {
            return Err("--archive-geometry and --recent-from go together".into())
        }
        (Some(_), Some(_)) if cli.first_shard_id.is_some() => {
            return Err("--first-shard-id is for single-tier runs".into())
        }
        (Some(archive), Some(recent_from)) => {
            return tiers(&cli, &store, first, covered, archive, recent_from);
        }
        (None, None) => {}
    }
    if cli.compare_map.is_some() {
        return Err("--compare-map applies to the two-tier census".into());
    }
    let sample = cli.sample.as_deref().map(load_sample).transpose()?;
    if cli.decoupled {
        return decoupled(&cli, &store, first, covered, sample.unwrap_or_default());
    }

    let compiled = *geometry_by_name(&cli.geometry)
        .ok_or_else(|| format!("unknown geometry {:?}", cli.geometry))?;
    let geometry = Geometry {
        directory_rows: cli
            .directory_rows_per_segment
            .unwrap_or(compiled.directory_rows),
        directory_row_bytes: cli
            .directory_row_bytes
            .unwrap_or(compiled.directory_row_bytes),
        page_rows: cli.page_rows_per_segment.unwrap_or(compiled.page_rows),
        inline_events: cli.inline_events.unwrap_or(compiled.inline_events),
        ..compiled
    };
    // A candidate the scheme would round up is a candidate whose reported cost
    // is not its cost, so it is refused rather than scored.
    geometry.validate()?;

    let policies: Vec<(String, SealPolicy)> = if cli.policies.is_empty() {
        default_policies(&geometry)
    } else {
        cli.policies
            .iter()
            .map(|text| Ok((text.clone(), parse_policy(text)?)))
            .collect::<Result<_, BoxError>>()?
    };

    // One pass, every policy fed from it. Holding the journal first and
    // replaying it per policy is what the earlier version did, and it does not
    // survive a genesis-to-tip journal: a hundred million events carrying a
    // heap-allocated script each is tens of gigabytes, far worse in memory than
    // on disk. Reading each height once and handing it to every sealer gives
    // the same "every policy sees exactly the same input" property for the cost
    // of one block at a time, and a second pass would buy nothing because the
    // run is dominated by reading and decoding the journal.
    let page_rows_per_segment = geometry.page_rows;
    let basis = if cli.unpacked {
        PageBasis::Fragments
    } else if cli.bulk_long {
        PageBasis::PackedOrdinary
    } else {
        PageBasis::Packed
    };
    if geometry != compiled {
        println!(
            "\nscoring against {} directory rows x at most {} entries ({} script count bound, {} B rows, {} inline \
events) and {} page rows, rather than the compiled {} x {} ({} scripts) and {}",
            geometry.directory_rows,
            geometry.directory_slots(),
            geometry.directory_capacity(),
            geometry.directory_row_bytes,
            geometry.inline_events,
            geometry.page_rows,
            compiled.directory_rows,
            compiled.directory_slots(),
            compiled.directory_capacity(),
            compiled.page_rows,
        );
        // The inline allowance is the one override that is not merely
        // arithmetic: it decides whether a history is paged, so it moves the
        // boundaries themselves. Saying so is the difference between a figure
        // that can be compared with the compiled run and one that cannot.
        if geometry.inline_events != compiled.inline_events {
            println!(
                "  the inline allowance moves the boundaries, not just the arithmetic: these \
shards are not the compiled run's shards rescored"
            );
        } else {
            println!("  segment and pinned-byte figures follow the override, nothing built does");
        }
    }
    // A policy whose script capacity exceeds a directory segment can seal into
    // a second one as a matter of routine, which is the one thing segments must
    // not be used for. This warns rather than refusing, unlike the page check
    // below, because the default sweep sets capacity to twice its target
    // deliberately — an inert ceiling, so that only the target bites — and
    // refusing it would make the tool unable to reproduce its own archived
    // runs. Whether the ceiling was reached is reported per policy either way,
    // in the directory segment count.
    let over: Vec<&str> = policies
        .iter()
        .filter(|(_, policy)| policy.scripts.capacity > geometry.directory_capacity())
        .map(|(name, _)| name.as_str())
        .collect();
    if !over.is_empty() {
        println!(
            "\nnote: {} allow more scripts than the {} a directory segment holds; \
a shard that reached that ceiling would need a second directory segment. Check the \
directory segment counts below before reading any of them as a single-segment result.",
            over.join(", "),
            geometry.directory_capacity(),
        );
    }
    if matches!(basis, PageBasis::Fragments) {
        println!(
            "sealing on a row per fragment, which is not what the builder emits; this reports \
what the journal would have cost before short histories shared rows, and must not be used to \
choose parameters for a set that will be published"
        );
    }
    // A policy that may exceed the table it is scored against would seal into a
    // second segment as a matter of routine, which is the one thing segments
    // must not be used for.
    for (name, policy) in &policies {
        if policy.page_rows.capacity > page_rows_per_segment {
            return Err(format!(
                "policy {name:?} allows {} page rows against a segment holding \
{page_rows_per_segment}; ordinary generations would stack segments",
                policy.page_rows.capacity
            )
            .into());
        }
    }

    // Where the shard-match counter spills its sorted runs. A directory the
    // operator names, because this is the one thing the census writes and it
    // should not invent a location for it.
    let spill = cli.shard_matches.as_deref();
    if let Some(dir) = spill {
        std::fs::create_dir_all(dir)?;
        println!(
            "\ncounting shard matches per script, spilling sorted runs under {}",
            dir.display()
        );
    }

    struct Run {
        name: String,
        policy: SealPolicy,
        sealer: Sealer,
        shards: Vec<SealedShard>,
        matches: Option<MatchCounter>,
    }
    let mut runs: Vec<Run> = policies
        .into_iter()
        .map(|(name, policy)| Run {
            sealer: {
                let mut sealer = Sealer::resume(
                    policy,
                    first,
                    basis,
                    geometry,
                    cli.first_shard_id.unwrap_or(0),
                );
                sealer.measure_placement(cli.placement || cli.single_lookup);
                sealer.measure_choice(cli.single_lookup);
                sealer.retain_scripts(spill.is_some() || sample.is_some());
                sealer
            },
            matches: spill.map(|dir| MatchCounter::new(dir, &name)),
            name,
            policy,
            shards: Vec::new(),
        })
        .collect();

    println!(
        "\n=== density across the chain ({} blocks per bucket) ===",
        cli.density_bucket
    );
    let mut bucket_start = first;
    let mut bucket_events = 0u64;
    let mut bucket_blocks = 0u64;
    for height in first..=covered {
        let events = store
            .events_at(height)?
            .ok_or_else(|| format!("height {height} is missing from the journal"))?;

        bucket_events += events.len() as u64;
        bucket_blocks += 1;
        if bucket_blocks == cli.density_bucket || height == covered {
            println!(
                "  {bucket_start:>8}-{height:<8} {:>7.1} events/block",
                bucket_events as f64 / bucket_blocks as f64
            );
            bucket_start = height + 1;
            bucket_events = 0;
            bucket_blocks = 0;
        }

        let script_events: Vec<_> = events
            .iter()
            .map(|(k, e)| {
                let bytes = k
                    .to_table_key()
                    .map(std::borrow::Cow::into_owned)
                    .unwrap_or_else(|| k.raw_bytes().to_vec());
                (transparent_filter::ScriptBytes::new(bytes), *e)
            })
            .collect();
        for (index, run) in runs.iter_mut().enumerate() {
            let sealed = run.sealer.push_block(height, &script_events)?;
            if index == 0 {
                print_sample(&sealed, sample.as_ref());
            }
            drain_scripts(&mut run.matches, sealed, &mut run.shards)?;
        }
    }

    for (index, run) in runs.iter_mut().enumerate() {
        let sealed: Vec<SealedShard> = run.sealer.finish().into_iter().collect();
        if index == 0 {
            print_sample(&sealed, sample.as_ref());
        }
        drain_scripts(&mut run.matches, sealed, &mut run.shards)?;
        // Only the first policy: the rows are per shard, and a full sweep
        // would bury the report under thousands of them.
        report(
            &run.name,
            &run.shards,
            &run.policy,
            &geometry,
            basis,
            cli.per_shard && index == 0,
        );
        if let Some(counter) = run.matches.take() {
            let distribution = counter.finish()?;
            distribution.report();
            // Priced at this geometry's own query sizes, because that is the
            // comparison: a wider table costs more per query and is asked
            // fewer of them, and only the product says which wins.
            distribution.report_cost(
                query_bytes(geometry.directory_rows, geometry.directory_row_bytes),
                query_bytes(geometry.page_rows, PAGE_ROW_BYTES),
            );
        }
    }

    Ok(())
}

/// The two-tier census: the publisher's own sealing, scored.
///
/// Archive geometry from the journal's first height to `recent_from - 1`,
/// recent geometry from there to the end, ids continuing across the change,
/// each tier at `SealPolicy::for_geometry`. Reports each tier's shards under
/// its own geometry, then the merged per-script distribution priced at each
/// tier's query sizes.
fn tiers(
    cli: &Cli,
    store: &EventStore,
    first: u64,
    covered: u64,
    archive_name: &str,
    recent_from: u64,
) -> Result<(), BoxError> {
    if cli.unpacked
        || cli.page_rows_per_segment.is_some()
        || cli.directory_rows_per_segment.is_some()
        || cli.directory_row_bytes.is_some()
        || cli.inline_events.is_some()
        || !cli.policies.is_empty()
    {
        return Err(
            "the two-tier census scores the publishable set; overrides and policy \
sweeps do not apply to it"
                .into(),
        );
    }
    let recent = *geometry_by_name(&cli.geometry)
        .ok_or_else(|| format!("unknown geometry {:?}", cli.geometry))?;
    let archive = *geometry_by_name(archive_name)
        .ok_or_else(|| format!("unknown geometry {archive_name:?}"))?;
    if archive.name == recent.name {
        return Err("the two tiers need two different geometries".into());
    }
    if recent_from <= first || recent_from > covered {
        return Err(format!("--recent-from {recent_from} is outside {first}-{covered}").into());
    }
    let archive_policy = SealPolicy::for_geometry(&archive);
    let recent_policy = SealPolicy::for_geometry(&recent);
    let basis = PageBasis::Packed;
    println!(
        "\ntwo tiers: {} {first}-{} at {archive_policy:?}, {} {recent_from}-{covered} at \
{recent_policy:?}",
        archive.name,
        recent_from - 1,
        recent.name
    );

    let spill = cli.shard_matches.as_deref();
    if let Some(dir) = spill {
        std::fs::create_dir_all(dir)?;
        println!(
            "counting shard matches per script across both tiers, spilling under {}",
            dir.display()
        );
    }
    let mut matches = spill.map(|dir| MatchCounter::new(dir, "tiers"));
    let mut sealer = Sealer::with_geometry(archive_policy, first, basis, archive);
    sealer.measure_placement(cli.placement || cli.single_lookup);
    sealer.measure_choice(cli.single_lookup);
    sealer.retain_scripts(spill.is_some());
    let mut archive_shards: Vec<SealedShard> = Vec::new();
    let mut recent_shards: Vec<SealedShard> = Vec::new();
    let mut tier = 0usize;

    println!(
        "\n=== density across the chain ({} blocks per bucket) ===",
        cli.density_bucket
    );
    let mut bucket_start = first;
    let mut bucket_events = 0u64;
    let mut bucket_blocks = 0u64;
    for height in first..=covered {
        if height == recent_from {
            // Exactly what the publisher does at the boundary: close the
            // archive sealer, resume the recent one with the next id.
            let sealed: Vec<SealedShard> = sealer.seal_at_geometry_change().into_iter().collect();
            drain_scripts_in_tier(&mut matches, sealed, &mut archive_shards, tier)?;
            let next_shard_id = sealer.next_shard_id();
            sealer = Sealer::resume(recent_policy, height, basis, recent, next_shard_id);
            sealer.measure_placement(cli.placement || cli.single_lookup);
            sealer.measure_choice(cli.single_lookup);
            sealer.retain_scripts(spill.is_some());
            tier = 1;
        }
        let events = store
            .events_at(height)?
            .ok_or_else(|| format!("height {height} is missing from the journal"))?;
        bucket_events += events.len() as u64;
        bucket_blocks += 1;
        if bucket_blocks == cli.density_bucket || height == covered {
            println!(
                "  {bucket_start:>8}-{height:<8} {:>7.1} events/block",
                bucket_events as f64 / bucket_blocks as f64
            );
            bucket_start = height + 1;
            bucket_events = 0;
            bucket_blocks = 0;
        }
        let script_events: Vec<_> = events
            .iter()
            .map(|(k, e)| {
                let bytes = k
                    .to_table_key()
                    .map(std::borrow::Cow::into_owned)
                    .unwrap_or_else(|| k.raw_bytes().to_vec());
                (transparent_filter::ScriptBytes::new(bytes), *e)
            })
            .collect();
        let sealed = sealer.push_block(height, &script_events)?;
        let into = if tier == 0 {
            &mut archive_shards
        } else {
            &mut recent_shards
        };
        drain_scripts_in_tier(&mut matches, sealed, into, tier)?;
    }
    let sealed: Vec<SealedShard> = sealer.finish().into_iter().collect();
    drain_scripts_in_tier(&mut matches, sealed, &mut recent_shards, tier)?;

    report(
        &format!("archive tier: {} {first}-{}", archive.name, recent_from - 1),
        &archive_shards,
        &archive_policy,
        &archive,
        basis,
        cli.per_shard,
    );
    report(
        &format!("recent tier: {} {recent_from}-{covered}", recent.name),
        &recent_shards,
        &recent_policy,
        &recent,
        basis,
        cli.per_shard,
    );
    println!(
        "\n=== whole set ===\n  shards {} ({} archive, {} recent), ids {}-{}",
        archive_shards.len() + recent_shards.len(),
        archive_shards.len(),
        recent_shards.len(),
        archive_shards
            .first()
            .map(|shard| shard.shard_id)
            .unwrap_or(0),
        recent_shards
            .last()
            .or(archive_shards.last())
            .map(|shard| shard.shard_id)
            .unwrap_or(0),
    );

    if let Some(counter) = matches.take() {
        let distribution = counter.finish()?;
        distribution.report();
        let [archive_only, recent_only, both] = distribution.tier_membership();
        println!(
            "    tiers        archive only {archive_only}, recent only {recent_only}, both {both}"
        );
        let totals = distribution.tier_totals();
        println!(
            "    archive      {} script-shard pairs, {} fragments; recent {} pairs, {} fragments",
            totals[0].shards, totals[0].fragments, totals[1].shards, totals[1].fragments
        );
        let archive_queries = (
            query_bytes(archive.directory_rows, archive.directory_row_bytes),
            query_bytes(archive.page_rows, PAGE_ROW_BYTES),
        );
        let recent_queries = (
            query_bytes(recent.directory_rows, recent.directory_row_bytes),
            query_bytes(recent.page_rows, PAGE_ROW_BYTES),
        );
        // Each tier at its own query sizes, summed per script before the
        // percentiles: the mixed-set figure that no pair of single-tier runs
        // can produce.
        distribution.report_cost_by_tier(
            [archive_queries, recent_queries],
            &format!(
                "archive {} B directory / {} B page, recent {} B directory / {} B page",
                archive_queries.0, archive_queries.1, recent_queries.0, recent_queries.1
            ),
        );
    }

    if let Some(path) = &cli.compare_map {
        let raw = std::fs::read(path)?;
        let map: transparent_filter::ShardMap = serde_json::from_slice(&raw)?;
        let predicted: Vec<&SealedShard> =
            archive_shards.iter().chain(recent_shards.iter()).collect();
        let mut disagreements = 0usize;
        if map.shards.len() != predicted.len() {
            println!(
                "\ncompare: the map holds {} shards, the census sealed {}",
                map.shards.len(),
                predicted.len()
            );
            disagreements += 1;
        }
        for (entry, shard) in map.shards.iter().zip(predicted.iter()) {
            let geometry = if shard.start_height < recent_from {
                archive.name
            } else {
                recent.name
            };
            let mut differences = Vec::new();
            if entry.shard_id != shard.shard_id {
                differences.push(format!("id {} vs {}", entry.shard_id, shard.shard_id));
            }
            if entry.start_height != shard.start_height || entry.end_height != shard.end_height {
                differences.push(format!(
                    "range {}-{} vs {}-{}",
                    entry.start_height, entry.end_height, shard.start_height, shard.end_height
                ));
            }
            if entry.geometry != geometry {
                differences.push(format!("geometry {} vs {geometry}", entry.geometry));
            }
            // The builder leaves out a script longer than a directory row can
            // name and counts it in the manifest as excluded; the sealer,
            // which never sees a script's length, counts it. The manifest
            // beside the map says how many, so the two counts are compared
            // on the same footing and the gap is printed rather than hidden.
            let excluded = std::fs::read(
                path.parent()
                    .unwrap_or_else(|| std::path::Path::new("."))
                    .join(&entry.manifest_digest)
                    .join("manifest.json"),
            )
            .ok()
            .and_then(|raw| serde_json::from_slice::<serde_json::Value>(&raw).ok())
            .and_then(|manifest| manifest["occupancy"]["excluded_scripts"].as_u64())
            .unwrap_or(0);
            if entry.scripts + excluded != shard.occupancy.scripts {
                differences.push(format!(
                    "scripts {} (+{excluded} excluded as oversized) vs {}",
                    entry.scripts, shard.occupancy.scripts
                ));
            } else if excluded > 0 {
                println!(
                    "compare: shard {} indexes {} scripts and excludes {excluded} oversized",
                    entry.shard_id, entry.scripts
                );
            }
            if entry.page_rows != shard.occupancy.page_rows {
                differences.push(format!(
                    "page rows {} vs {}",
                    entry.page_rows, shard.occupancy.page_rows
                ));
            }
            if entry.sealed != shard.reason.is_some() {
                differences.push(format!(
                    "sealed {} vs {}",
                    entry.sealed,
                    shard.reason.is_some()
                ));
            }
            if !differences.is_empty() {
                disagreements += 1;
                println!(
                    "compare: shard {} published vs predicted: {}",
                    entry.shard_id,
                    differences.join(", ")
                );
            }
        }
        if disagreements > 0 {
            return Err(format!(
                "{disagreements} disagreement(s) between {} and the census",
                path.display()
            )
            .into());
        }
        println!(
            "\ncompare: {} agrees with the census on every shard's id, range, geometry, \
scripts, page rows and seal state",
            path.display()
        );
    }
    Ok(())
}

/// The scripts of a workload sample (`sample.json`), as raw bytes.
fn load_sample(path: &std::path::Path) -> Result<HashSet<Vec<u8>>, BoxError> {
    let sample: serde_json::Value = serde_json::from_slice(&std::fs::read(path)?)?;
    let mut scripts = HashSet::new();
    for client in sample["clients"]
        .as_array()
        .ok_or("sample has no clients")?
    {
        for script in client["scripts"]
            .as_array()
            .ok_or("client has no scripts")?
        {
            scripts.insert(hex::decode(script.as_str().ok_or("script is not hex")?)?);
        }
    }
    Ok(scripts)
}

/// `sample` rows: each sampled script's page fragments in each shard it is
/// active in. Sealed shards and the tail alike; zero fragments means every
/// event was inline.
fn print_sample(shards: &[SealedShard], sample: Option<&HashSet<Vec<u8>>>) {
    let Some(sample) = sample else { return };
    for shard in shards {
        for (script, fragments) in shard.scripts.iter().flatten() {
            if sample.contains(script) {
                println!(
                    "sample\t{}\t{}\t{fragments}",
                    shard.shard_id,
                    hex::encode(script)
                );
            }
        }
    }
}

/// What one query costs at a table of `rows` rows: upload, response and
/// published setup per segment, at the native profile wallets use.
fn prices(directory_rows: u64, page_rows: u64) {
    let native = transparent_native::profile_for("pages");
    let blocks = PAGE_ROW_BYTES / native.instance_bytes();
    println!(
        "prices\tdirectory_rows\t{directory_rows}\tdirectory_query\t{}\tpage_rows\t{page_rows}\tpage_query\t{}\tresponse\t{}\tsetup\t{}",
        query_bytes(directory_rows, transparent_shard::DIRECTORY_ROW_BYTES),
        query_bytes(page_rows, PAGE_ROW_BYTES),
        16 + blocks * native.block_response_bytes(),
        blocks * native.block_public_bytes(),
    );
}

fn reason_label(reason: Option<SealReason>) -> String {
    match reason {
        None => "tail".to_string(),
        Some(SealReason::ReachedTarget(q)) => format!("target:{q}"),
        Some(SealReason::WouldExceedCapacity(q)) => format!("capacity:{q}"),
        Some(SealReason::BlockExceedsCapacity(q)) => format!("oversized:{q}"),
        Some(SealReason::GeometryChanged) => "geometry-change".to_string(),
        Some(SealReason::ChildLimit) => "child-limit".to_string(),
        Some(SealReason::DirectorySealed) => "directory-sealed".to_string(),
    }
    .replace(' ', "_")
}

/// The decoupled census: directory shards with their own page shards.
fn decoupled(
    cli: &Cli,
    store: &EventStore,
    first: u64,
    covered: u64,
    sample: HashSet<Vec<u8>>,
) -> Result<(), BoxError> {
    if cli.unpacked
        || cli.page_rows_per_segment.is_some()
        || cli.directory_rows_per_segment.is_some()
        || cli.directory_row_bytes.is_some()
        || cli.inline_events.is_some()
        || !cli.policies.is_empty()
        || cli.shard_matches.is_some()
        || cli.single_lookup
    {
        return Err(
            "the decoupled census takes only --directory-rows, --page-rows, \
--max-page-children, --page-entry-header, --placement and --sample"
                .into(),
        );
    }
    let directory_rows = cli.directory_rows.expect("required by clap");
    let page_rows = cli.page_rows.expect("required by clap");
    let geometry = Geometry {
        name: "decoupled",
        directory_rows,
        page_rows,
        ..transparent_shard::layout::DECOUPLED_2K_8K
    };
    geometry.validate()?;
    if cli.max_page_children == 0 || cli.max_page_children > 32 {
        return Err("--max-page-children must be 1 to 32 (five bits in the entry)".into());
    }
    let policy = DecoupledPolicy::scoring(&geometry, cli.max_page_children, cli.page_entry_header);
    println!(
        "\ndecoupled: directory {directory_rows} rows, page shards {page_rows} rows, at most {} \
page shards, {}-byte page entry header; {policy:?}",
        cli.max_page_children, cli.page_entry_header
    );
    let mut sealer =
        DisplacementSealer::new(policy, geometry, first, cli.first_shard_id.unwrap_or(0));
    sealer.measure_placement(cli.placement);
    sealer.watch(sample);
    let mut shards: Vec<SealedDirectory> = Vec::new();
    let keep = |mut shard: SealedDirectory, shards: &mut Vec<SealedDirectory>| {
        for chain in std::mem::take(&mut shard.watched) {
            let runs: Vec<String> = chain
                .runs
                .iter()
                .map(|run| format!("{}:{}:{}", run.child, run.fragments, run.events))
                .collect();
            println!(
                "sample_chain\t{}\t{}\t{}\t{}",
                shard.shard_id,
                hex::encode(&chain.script),
                chain.events,
                runs.join(",")
            );
        }
        shards.push(shard);
    };
    for height in first..=covered {
        let events = store
            .events_at(height)?
            .ok_or_else(|| format!("height {height} is missing from the journal"))?;
        for shard in sealer.push_block(height, &events)? {
            keep(shard, &mut shards);
        }
    }
    if let Some(shard) = sealer.finish() {
        keep(shard, &mut shards);
    }

    let directory_payload = (geometry.directory_row_bytes - 4) as u64;
    let directory_segments = |shard: &SealedDirectory| -> u64 {
        shard.placement.map_or_else(
            || {
                u64::from(transparent_shard::layout::segments_for(
                    shard.occupancy.directory_bytes.div_ceil(directory_payload),
                    directory_rows,
                ))
            },
            |p| u64::from(p.segments),
        )
    };
    let sealed = shards.iter().filter(|s| s.reason.is_some()).count();
    println!(
        "\n=== decoupled {directory_rows}/{page_rows} ===\n  directory shards {} ({sealed} sealed, {} tail)",
        shards.len(),
        shards.len() - sealed
    );
    let mut by_reason: std::collections::BTreeMap<String, usize> = Default::default();
    let mut child_reasons: std::collections::BTreeMap<String, usize> = Default::default();
    for shard in &shards {
        *by_reason.entry(reason_label(shard.reason)).or_default() += 1;
        for child in &shard.children {
            *child_reasons.entry(reason_label(child.reason)).or_default() += 1;
        }
    }
    for (reason, count) in &by_reason {
        println!("  directory sealed by {reason:<28} {count}");
    }
    for (reason, count) in &child_reasons {
        println!("  page shard sealed by {reason:<27} {count}");
    }
    println!(
        "  per_directory\tshard_id\tstart\tend\tblocks\tscripts\tdirectory_bytes\tscript_fill\tbyte_fill\tchildren\tpaged_scripts\tdirectory_segments\treason"
    );
    for shard in &shards {
        println!(
            "  per_directory\t{}\t{}\t{}\t{}\t{}\t{}\t{:.4}\t{:.4}\t{}\t{}\t{}\t{}",
            shard.shard_id,
            shard.start_height,
            shard.end_height,
            shard.occupancy.blocks,
            shard.occupancy.scripts,
            shard.occupancy.directory_bytes,
            shard.occupancy.scripts as f64 / policy.scripts.capacity as f64,
            shard.occupancy.directory_bytes as f64 / policy.directory_bytes.capacity as f64,
            shard.children.len(),
            shard.occupancy.paged_scripts,
            directory_segments(shard),
            reason_label(shard.reason),
        );
    }
    println!(
        "  per_child\tshard_id\tchild\tstart\tend\tblocks\tpage_rows\tfragments\truns\tpaged_events\tevent_bytes\tpage_segments\treason"
    );
    let row_payload = transparent_shard::packing::ROW_PAYLOAD as u64;
    let (mut rows, mut fragments, mut event_bytes, mut page_segments) = (0u64, 0u64, 0u64, 0u64);
    let mut child_rows: Vec<u64> = Vec::new();
    for shard in &shards {
        for child in &shard.children {
            let segments = u64::from(transparent_shard::layout::segments_for(
                child.occupancy.page_rows,
                page_rows,
            ));
            println!(
                "  per_child\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                shard.shard_id,
                child.index,
                child.start_height,
                child.end_height,
                child.occupancy.blocks,
                child.occupancy.page_rows,
                child.occupancy.fragments,
                child.occupancy.runs,
                child.occupancy.paged_events,
                child.occupancy.demand.event_bytes(),
                segments,
                reason_label(child.reason),
            );
            rows += child.occupancy.page_rows;
            fragments += child.occupancy.fragments;
            event_bytes += child.occupancy.demand.event_bytes();
            page_segments += segments;
            if child.reason.is_some() {
                child_rows.push(child.occupancy.page_rows);
            }
        }
    }
    let mut children: Vec<u64> = shards.iter().map(|s| s.children.len() as u64).collect();
    describe("children", &mut children);
    describe("sealed child rows", &mut child_rows);
    let header = cli.page_entry_header as u64;
    println!(
        "  page fill   rows {:.1}% of {page_segments} segments; row bytes {:.1}% \
({} B entry headers, of which {} B are the chain fields beyond 34)",
        rows as f64 / (page_segments * page_rows) as f64 * 100.0,
        if rows == 0 {
            0.0
        } else {
            (fragments * header + event_bytes) as f64 / (rows * row_payload) as f64 * 100.0
        },
        fragments * header,
        fragments * header.saturating_sub(34),
    );
    let mut chains = vec![0u64; cli.max_page_children as usize + 1];
    for shard in &shards {
        for (runs, count) in shard.occupancy.chain_lengths.iter().enumerate() {
            chains[runs] += count;
        }
    }
    let paged: u64 = chains[1..].iter().sum();
    let at = |p: f64| -> usize {
        let wanted = (p / 100.0 * paged as f64).ceil() as u64;
        let mut seen = 0;
        for (runs, count) in chains.iter().enumerate().skip(1) {
            seen += count;
            if seen >= wanted {
                return runs;
            }
        }
        0
    };
    println!(
        "  chains      {paged} paged script-shard pairs of {}; runs p50 {} p95 {} p99 {} max {}",
        chains.iter().sum::<u64>(),
        at(50.0),
        at(95.0),
        at(99.0),
        chains.iter().rposition(|c| *c > 0).unwrap_or(0),
    );
    for (runs, count) in chains.iter().enumerate().filter(|(_, c)| **c > 0) {
        println!("  chain_length\t{runs}\t{count}");
    }
    let directory_pinned: u64 = shards
        .iter()
        .map(|s| directory_segments(s) * geometry.directory_bytes_per_segment())
        .sum();
    let page_pinned = page_segments * geometry.page_bytes_per_segment();
    println!(
        "  pinned      directory {:.2} GB, pages {:.2} GB, total {:.2} GB",
        directory_pinned as f64 / 1e9,
        page_pinned as f64 / 1e9,
        (directory_pinned + page_pinned) as f64 / 1e9
    );
    prices(directory_rows, page_rows);
    Ok(())
}

/// Feeds each sealed shard's scripts to the counter and drops them.
///
/// The dropping is the point. [`SealedShard::scripts`] is one shard's set,
/// which is bounded; keeping every shard's would hold the journal's whole
/// script set, and this census exists partly because an earlier version could
/// not survive a genesis-to-tip journal in memory.
fn drain_scripts(
    matches: &mut Option<MatchCounter>,
    sealed: Vec<SealedShard>,
    into: &mut Vec<SealedShard>,
) -> Result<(), BoxError> {
    drain_scripts_in_tier(matches, sealed, into, 0)
}

/// [`drain_scripts`], tagging each occurrence with the tier it came from.
fn drain_scripts_in_tier(
    matches: &mut Option<MatchCounter>,
    sealed: Vec<SealedShard>,
    into: &mut Vec<SealedShard>,
    tier: usize,
) -> Result<(), BoxError> {
    for mut shard in sealed {
        if let (Some(scripts), Some(counter)) = (shard.scripts.take(), matches.as_mut()) {
            for (script, fragments) in scripts {
                counter.record_in_tier(&script, fragments, tier)?;
            }
        }
        into.push(shard);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use transparent_shard::layout::DECOUPLED_2K_8K;

    /// The coupled v11 shapes the archived censuses were taken at, which the
    /// census still scores: no longer in the registry.
    const RECENT_8K: Geometry = Geometry {
        name: "recent-8k",
        directory_rows: 8_192,
        page_rows: 8_192,
        ..DECOUPLED_2K_8K
    };
    const ARCHIVE_WIDE: Geometry = Geometry {
        name: "archive-wide",
        directory_rows: 32_768,
        page_rows: 65_536,
        ..DECOUPLED_2K_8K
    };

    /// At the compiled geometry the sweep is pinned, so a change to it is a
    /// deliberate edit. The archived censuses under
    /// `evidence/transparent/baselines/` were taken at the v7 layout's
    /// 98,304 / 4,096 / 8,192 / 12,288 / 16,384 / 24,576. v8's 16-slot row and
    /// v9's 21-slot row both move the sweep with directory capacity, so
    /// comparisons against those archives are rebased and must say so.
    #[test]
    fn the_default_sweep_is_unchanged_at_the_compiled_geometry() {
        let policies = default_policies(&RECENT_8K);
        let scripts: Vec<u64> = policies.iter().map(|(_, p)| p.scripts.target).collect();
        assert_eq!(
            scripts,
            vec![407_260, 16_969, 33_938, 50_907, 67_876, 101_814]
        );
        // Every entry seals pages at the geometry's own limit, so the sweep
        // varies the script limit and nothing else.
        for (name, policy) in &policies {
            assert_eq!(policy.page_rows.target, 7_936, "{name}");
            assert_eq!(policy.page_rows.capacity, 8_192, "{name}");
        }
    }

    /// The first entry is what the publisher would actually seal at, because
    /// `--per-shard` reports the first policy only and per-shard boundaries are
    /// worth having for the real one rather than an arbitrary sweep point.
    #[test]
    fn the_first_policy_is_the_one_the_publisher_would_use() {
        for geometry in transparent_shard::layout::PROFILES {
            let (name, first) = default_policies(geometry).remove(0);
            assert_eq!(first, SealPolicy::for_geometry(geometry), "{name}");
            assert!(name.starts_with(geometry.name), "{name}");
        }
    }

    /// The whole point of deriving the sweep: at a wide geometry it must scale,
    /// not stay pinned to the compiled table. A sweep that sealed a 65,536-row
    /// page table at 8,192 rows would report a page-limit result and call it a
    /// script-limit one.
    #[test]
    fn the_sweep_follows_a_wider_geometry() {
        let policies = default_policies(&ARCHIVE_WIDE);
        let scripts: Vec<u64> = policies.iter().map(|(_, p)| p.scripts.target).collect();
        assert_eq!(
            scripts,
            vec![1_629_038, 67_876, 135_753, 203_629, 271_506, 407_259]
        );
        for (name, policy) in &policies {
            assert_eq!(policy.page_rows.capacity, 65_536, "{name}");
            assert_eq!(policy.page_rows.target, 63_488, "{name}");
        }
        // And no swept target may reach the derived one, or the sweep would
        // duplicate the policy it is meant to sit below.
        assert!(scripts[1..].iter().all(|s| *s < scripts[0]));
    }
}
