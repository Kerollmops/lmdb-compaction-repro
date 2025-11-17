use anyhow::bail;
use heed::{
    Database,
    types::{Bytes, Str},
};
use rand::prelude::*;

use std::{collections::HashSet, path::Path};

const FOUR_MIB: usize = 4 * 1024 * 1024;
const HUNDRED_MIB: usize = 100 * 1024 * 1024;

fn main() -> anyhow::Result<()> {
    let path = Path::new("lmdb-compaction-repro");
    let _ = std::fs::create_dir_all(path);

    let mut rng = rand::rngs::StdRng::seed_from_u64(42);
    let keys: HashSet<u32> = (0..100).map(|_| rng.next_u32()).collect();

    // 1. Open for 5 GiB and write as much as possible
    let size = 5 * 1024 * 1024 * 1024; // 5 GiB
    let env = unsafe { heed::EnvOpenOptions::new().map_size(size).open(path)? };
    let count = write_as_much_as_possible(&env, &keys, &mut rng)?;
    eprintln!("Writing into {size}B stopped after {count} counts");

    // 2. reopen for 10 GiB and write as much as possible
    let size = 10 * 1024 * 1024 * 1024; // 10 GiB
    env.prepare_for_closing().wait();
    let env = unsafe { heed::EnvOpenOptions::new().map_size(size).open(path)? };
    let count = write_as_much_as_possible(&env, &keys, &mut rng)?;
    eprintln!("Writing into {size}B stopped after {count} counts");

    // 3. a. Compact the environment and measure how much you can write.
    //       By using the actual compaction method
    let compact_path = Path::new("compact.mdb");
    let mut file = std::fs::File::create(compact_path)?;
    env.copy_to_file(&mut file, heed::CompactionOption::Enabled)?;
    std::fs::rename(compact_path, path.join("data.mdb"))?;

    env.prepare_for_closing().wait();
    let env = unsafe {
        heed::EnvOpenOptions::new()
            .map_size(1024 * 1024 * 1024 * 20) // 20 GiB
            .open(path)?
    };
    let count = write_as_much_as_possible(&env, &keys, &mut rng)?;
    eprintln!("Writing into 20 GiB stopped after {count} counts");

    // 3. b. Dump and load the environment and measure how much you can write.
    //       By using the mdb_dump and mdb_load commands
    // TODO

    let rtxn = env.read_txn()?;
    let db: Database<Str, Bytes> = env.open_database(&rtxn, None)?.unwrap();
    let stats = db.stat(&rtxn)?;

    eprintln!("Stats: {:?}", stats);
    eprintln!(
        "Used: {}B",
        (stats.page_size as usize) * (stats.overflow_pages + stats.leaf_pages + stats.branch_pages)
    );

    let file = env.try_clone_inner_file()?;
    eprintln!("Inner file size: {}B", file.metadata()?.len());

    Ok(())
}

/// Returns the number of times it was capable of updating the whole
/// set of provided keys until it triggered a map full error.
fn write_as_much_as_possible<R: rand::Rng>(
    env: &heed::Env,
    keys: &HashSet<u32>,
    rng: &mut R,
) -> anyhow::Result<usize> {
    let mut i = 0;
    let mut buffer = Vec::<u8>::new();
    loop {
        let mut wtxn = env.write_txn()?;
        let db: Database<Str, Bytes> = env.open_database(&wtxn, None)?.unwrap();

        for key in keys {
            let key = key.to_string();
            let min_len = db.get(&wtxn, &key)?.map_or(FOUR_MIB, |v| v.len());
            let new_len = rng.random_range(min_len..HUNDRED_MIB);
            buffer.resize(new_len, 0);
            rng.fill(&mut buffer[..]);
            match db.put(&mut wtxn, &key, &buffer) {
                Err(heed::Error::Mdb(heed::MdbError::MapFull)) => return Ok(i),
                Err(error) => bail!(error),
                Ok(()) => (),
            }
        }

        match wtxn.commit() {
            Err(heed::Error::Mdb(heed::MdbError::MapFull)) => return Ok(i),
            Err(error) => bail!(error),
            Ok(()) => (),
        }

        i += 1;
    }
}
