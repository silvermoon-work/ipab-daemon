use ipab_host::TestCheckpoints;
use std::{
    fs, io,
    path::PathBuf,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

pub(crate) fn from_env() -> io::Result<TestCheckpoints> {
    let Some(dir) = std::env::var_os("IPABD_TEST_CHECKPOINTS").map(PathBuf::from) else {
        return Ok(TestCheckpoints::default());
    };
    if !dir.is_absolute() || !dir.is_dir() {
        return Err(io::Error::other("invalid test checkpoint directory"));
    }
    Ok(TestCheckpoints(Some(Arc::new(move |name| {
        let pause = dir.join(format!("{name}.pause"));
        if !pause.try_exists()? {
            return Ok(());
        }
        fs::write(dir.join(format!("{name}.reached")), b"")?;
        let deadline = Instant::now() + Duration::from_secs(25);
        while pause.try_exists()? {
            if Instant::now() >= deadline {
                return Err(io::Error::other(format!(
                    "test checkpoint timed out: {name}"
                )));
            }
            thread::sleep(Duration::from_millis(10));
        }
        fs::write(dir.join(format!("{name}.released")), b"")
    }))))
}
