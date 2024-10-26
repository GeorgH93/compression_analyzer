use std::fs::File;
use std::io::Read;
use std::time::Instant;
use flate2::Compression;
use flate2::write::{GzEncoder, ZlibEncoder};
use bzip2::write::BzEncoder;
use xz2::write::XzEncoder;
use std::io::Write;
use tokio;
use futures::future::join_all;
use std::sync::Arc;
use indicatif::{ProgressBar, ProgressStyle, MultiProgress};

#[derive(Clone)]
struct CompressionResult {
    method: String,
    level: u32,
    original_size: usize,
    compressed_size: usize,
    compression_time_ms: f64,
    decompression_time_ms: f64,
    ratio: f64,
    compression_speed_mbs: f64,
    decompression_speed_mbs: f64,
}

fn format_size(size: usize) -> String {
    if size < 1024 {
        format!("{}B", size)
    } else if size < 1024 * 1024 {
        format!("{:.2}KB", size as f64 / 1024.0)
    } else {
        format!("{:.2}MB", size as f64 / (1024.0 * 1024.0))
    }
}

fn print_result_line(result: &CompressionResult) {
    let space_saved = (1.0 - (result.compressed_size as f64 / result.original_size as f64)) * 100.0;
    println!("{:<10} {:>4} {:>12} {:>9.2}x {:>11.2} {:>11.2} {:>11.1}%",
            result.method,
            result.level,
            format_size(result.compressed_size),
            result.ratio,
            result.compression_speed_mbs,
            result.decompression_speed_mbs,
            space_saved);
}

async fn test_compression(
    data: Arc<Vec<u8>>, 
    method: &str, 
    level: u32,
    progress_bar: ProgressBar
) -> Option<CompressionResult> {
    progress_bar.set_message(format!("{} (level {})", method, level));
    
    // Move compression work to a blocking thread to not block the async runtime
    let result = tokio::task::spawn_blocking({
        let method = method.to_string();
        let data = data.clone();
        let progress_bar = progress_bar.clone();
        move || {
            let original_size = data.len();
            let mut compressed = Vec::new();
            
            progress_bar.set_message(format!("{} (level {}) - Compressing", method, level));
            let start = Instant::now();
            
            // Compression
            match method.as_str() {
                "gzip" => {
                    let mut encoder = GzEncoder::new(Vec::new(), Compression::new(level));
                    if encoder.write_all(&data).is_err() { return None; }
                    if let Ok(result) = encoder.finish() {
                        compressed = result;
                    } else {
                        return None;
                    }
                }
                "zlib" => {
                    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::new(level));
                    if encoder.write_all(&data).is_err() { return None; }
                    if let Ok(result) = encoder.finish() {
                        compressed = result;
                    } else {
                        return None;
                    }
                }
                "bzip2" => {
                    let mut encoder = BzEncoder::new(Vec::new(), bzip2::Compression::new(level));
                    if encoder.write_all(&data).is_err() { return None; }
                    if let Ok(result) = encoder.finish() {
                        compressed = result;
                    } else {
                        return None;
                    }
                }
                "xz" => {
                    let mut encoder = XzEncoder::new(Vec::new(), level as u32);
                    if encoder.write_all(&data).is_err() { return None; }
                    if let Ok(result) = encoder.finish() {
                        compressed = result;
                    } else {
                        return None;
                    }
                }
                _ => return None,
            }
            
            let compression_time = start.elapsed();
            let compressed_size = compressed.len();
            
            progress_bar.set_message(format!("{} (level {}) - Decompressing", method, level));
            
            // Decompression
            let start = Instant::now();
            let mut decompressed = Vec::new();
            
            match method.as_str() {
                "gzip" => {
                    let mut decoder = flate2::read::GzDecoder::new(&compressed[..]);
                    if decoder.read_to_end(&mut decompressed).is_err() { return None; }
                }
                "zlib" => {
                    let mut decoder = flate2::read::ZlibDecoder::new(&compressed[..]);
                    if decoder.read_to_end(&mut decompressed).is_err() { return None; }
                }
                "bzip2" => {
                    let mut decoder = bzip2::read::BzDecoder::new(&compressed[..]);
                    if decoder.read_to_end(&mut decompressed).is_err() { return None; }
                }
                "xz" => {
                    let mut decoder = xz2::read::XzDecoder::new(&compressed[..]);
                    if decoder.read_to_end(&mut decompressed).is_err() { return None; }
                }
                _ => return None,
            }
            
            let decompression_time = start.elapsed();
            
            // Verify decompression was successful
            if decompressed != *data {
                return None;
            }
            
            let compression_time_ms = compression_time.as_secs_f64() * 1000.0;
            let decompression_time_ms = decompression_time.as_secs_f64() * 1000.0;
            
            let result = CompressionResult {
                method: method.to_string(),
                level,
                original_size,
                compressed_size,
                compression_time_ms,
                decompression_time_ms,
                ratio: original_size as f64 / compressed_size as f64,
                compression_speed_mbs: (original_size as f64 / compression_time.as_secs_f64()) / (1024.0 * 1024.0),
                decompression_speed_mbs: (original_size as f64 / decompression_time.as_secs_f64()) / (1024.0 * 1024.0),
            };
            
            progress_bar.finish_with_message(format!(
                "{} (level {}) - Complete: {}, {:.2}x ratio, {:.2} MB/s comp, {:.2} MB/s decomp",
                method,
                level,
                format_size(compressed_size),
                result.ratio,
                result.compression_speed_mbs,
                result.decompression_speed_mbs
            ));
            
            Some(result)
        }
    }).await.unwrap_or(None);

    result
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 2 {
        println!("Usage: {} <filename>", args[0]);
        return Ok(());
    }
    
    let mut file = File::open(&args[1])?;
    let mut data = Vec::new();
    file.read_to_end(&mut data)?;
    let data = Arc::new(data);
    
    let original_size = data.len();
    println!("\nAnalyzing file: {} ({})", args[1], format_size(original_size));
    println!("Running compression tests in parallel...\n");
    
    // Set up progress bars
    let multi_progress = MultiProgress::new();
    let progress_style = ProgressStyle::default_bar()
        .template("{spinner:.green} {msg}")
        .unwrap()
        .tick_chars("⠁⠂⠄⡀⢀⠠⠐⠈ ");
    
    // Create a vector of futures for all compression tests
    let mut futures = Vec::new();
    let mut results = Vec::new();
    
    for method in &["gzip", "zlib", "bzip2", "xz"] {
        for level in 1..=9 {
            let progress_bar = multi_progress.add(ProgressBar::new_spinner());
            progress_bar.set_style(progress_style.clone());
            
            let future = test_compression(data.clone(), method, level, progress_bar.clone());
            futures.push(future);
        }
    }
    
    // Wait for all compression tests to complete
    for future in futures {
        if let Some(result) = future.await {
            results.push(result);
        }
    }
    
    // Sort results by compression ratio
    results.sort_by(|a, b| b.ratio.partial_cmp(&a.ratio).unwrap());
    
    // Print final sorted results
    println!("\nResults (Sorted by Compression Ratio):");
    println!("{:-<80}", "");
    println!("{:<10} {:>4} {:>12} {:>10} {:>12} {:>12} {:>12}", 
             "Method", "Lvl", "Comp Size", "Ratio", "Comp MB/s", "Decomp MB/s", "Space Saved");
    println!("{:-<80}", "");
    
    for result in &results {
        print_result_line(result);
    }
    
    println!("{:-<80}", "");
    
    // Print summary
    let best_ratio = results.iter().max_by(|a, b| a.ratio.partial_cmp(&b.ratio).unwrap()).unwrap();
    let fastest_comp = results.iter().max_by(|a, b| a.compression_speed_mbs.partial_cmp(&b.compression_speed_mbs).unwrap()).unwrap();
    let fastest_decomp = results.iter().max_by(|a, b| a.decompression_speed_mbs.partial_cmp(&b.decompression_speed_mbs).unwrap()).unwrap();
    
    println!("\nBest Results:");
    println!("Best Compression:     {} (level {}) - {:.2}x ratio, size: {}", 
             best_ratio.method, best_ratio.level, best_ratio.ratio, format_size(best_ratio.compressed_size));
    println!("Fastest Compression:  {} (level {}) - {:.2} MB/s", 
             fastest_comp.method, fastest_comp.level, fastest_comp.compression_speed_mbs);
    println!("Fastest Decompression: {} (level {}) - {:.2} MB/s", 
             fastest_decomp.method, fastest_decomp.level, fastest_decomp.decompression_speed_mbs);
    
    Ok(())
}
