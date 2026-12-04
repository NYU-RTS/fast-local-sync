use std::fs::{File, Metadata, symlink_metadata};
use std::io::{ErrorKind, Read};
use std::path::Path;
use tracing::debug;

fn copy(source: &Path) -> std::io::Result<u64> {
    let mut fp = File::open(source)?;
    let mut buf = vec![0u8; 1048576];
    let mut count = 0;
    loop {
        let ret = fp.read(&mut buf)?;
        if ret == 0 {
            break;
        }
        std::hint::black_box(&buf);
        count += ret as u64;
    }
    return Ok(count);
}

fn copy_data(source: &Path, source_metadata: &Metadata) -> std::io::Result<u64> {
    if source_metadata.is_symlink() {
        return Ok(0);
    }

    if source_metadata.is_file() {
        debug!("copy_file regular file {:?}", source);
        return copy(source);
    }

    #[cfg(feature = "unixdev")]
    {
        use std::os::unix::fs::FileTypeExt;

        if source_metadata.file_type().is_socket() {
            return Ok(0);
        }
    }

    #[cfg(feature = "unixdev")]
    {
        use std::os::unix::fs::FileTypeExt;

        if source_metadata.file_type().is_fifo() {
            return Ok(0);
        }
    }

    #[cfg(feature = "unixdev")]
    {
        use nix::sys::stat::{SFlag, lstat};

        let file_stat = lstat(source)?;

        // Block device
        if file_stat.st_mode & SFlag::S_IFBLK.bits() != 0 {
            return Ok(0);
        }

        // Character device
        if file_stat.st_mode & SFlag::S_IFCHR.bits() != 0 {
            return Ok(0);
        }
    }

    Err(std::io::Error::new(
        ErrorKind::Other,
        format!("Don't know how to copy entry, type unsupported: {:?}", source),
    ))
}

pub fn copy_file(source: &Path) -> std::io::Result<u64> {
    debug!("copy_file {:?}", source);

    let source_metadata = symlink_metadata(source)?;

    let size = copy_data(source, &source_metadata)?;

    Ok(size)
}
