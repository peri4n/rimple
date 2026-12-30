
use log::info;
use rimple::db;

fn main() -> anyhow::Result<()> {
    env_logger::init();

    info!("Starting Simple DB");
    let _ = db::SimpleDB::new("mydb", 4096)?;

    info!("Listening to requests");
    Ok(())
}
