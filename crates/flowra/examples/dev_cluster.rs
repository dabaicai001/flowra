mod support;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::path::Path::new("run/cluster");
    std::fs::create_dir_all("run")?;
    support::generate(dir, 9751, true)?;
    println!("Created one-day localhost development credentials and configs in run/cluster");
    Ok(())
}
