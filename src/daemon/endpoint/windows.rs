use interprocess::os::windows::{
    named_pipe::{
        PipeListenerOptions,
        pipe_mode::Bytes,
        tokio::{PipeListener, PipeStream},
    },
    security_descriptor::SecurityDescriptor,
};
use std::{
    fs::OpenOptions,
    io,
    os::windows::{
        fs::OpenOptionsExt,
        io::{AsHandle, OwnedHandle},
    },
    path::Path,
    time::Duration,
};
use widestring::U16CString;
use win_authorization_sys::{
    ObjectType, SecurityDescriptor as OwnerDescriptor, SecurityInformation, get_security_info,
};
use windows_token::{Sid, Token};

const TOKEN_QUERY: u32 = 0x0008;
const ERROR_PIPE_BUSY: i32 = 231;

fn current_user() -> io::Result<Sid> {
    Token::open_current_process_with_access(TOKEN_QUERY)
        .and_then(|token| token.user_sid())
        .map_err(io::Error::other)
}

pub(crate) fn validate(instance: &Path) -> io::Result<()> {
    if !instance.to_str().is_some_and(|name| {
        !name.is_empty()
            && name.len() <= 64
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    }) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Windows control_socket must be a 1 to 64 character instance name (letters, digits, '-' or '_')",
        ));
    }
    Ok(())
}

fn pipe_name(instance: &Path, user: &Sid) -> String {
    format!(
        r"\\.\pipe\spill.{}.{}",
        user.to_display_string(),
        instance.display()
    )
}

pub(crate) struct Listener(PipeListener<Bytes, Bytes>);

impl Listener {
    pub(crate) fn bind(instance: &Path) -> io::Result<Self> {
        let user = current_user()?;
        let name = pipe_name(instance, &user);
        let sid = user.to_display_string();
        let sddl = U16CString::from_str(format!("O:{sid}D:P(A;;GA;;;{sid})"))
            .expect("SID descriptor contains no NUL");
        let descriptor = SecurityDescriptor::deserialize(&sddl)?;
        PipeListenerOptions::new()
            .path(name.as_str())
            .accept_remote(false)
            .security_descriptor(Some(descriptor))
            .create_tokio_duplex()
            .map(Self)
            .map_err(|error| {
                if error.kind() == io::ErrorKind::PermissionDenied
                    || error.raw_os_error() == Some(ERROR_PIPE_BUSY)
                {
                    io::Error::new(
                        io::ErrorKind::AddrInUse,
                        format!("control pipe already in use or preclaimed: {name}"),
                    )
                } else {
                    io::Error::new(
                        error.kind(),
                        format!("cannot bind control pipe {name}: {error}"),
                    )
                }
            })
    }

    pub(crate) async fn accept(&self) -> io::Result<PipeStream<Bytes, Bytes>> {
        self.0.accept().await
    }
}

pub(crate) async fn connect(instance: &Path) -> io::Result<PipeStream<Bytes, Bytes>> {
    validate(instance)?;
    let user = current_user()?;
    let name = pipe_name(instance, &user);
    const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;
    const SECURITY_IDENTIFICATION: u32 = 0x0001_0000;
    let file = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(FILE_FLAG_OVERLAPPED)
                // Do not let a preclaimed endpoint impersonate this client.
                .security_qos_flags(SECURITY_IDENTIFICATION)
                .open(&name)
            {
                Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                result => return result,
            }
        }
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "control pipe is busy"))??;
    // Bind identity to the connected object as well as the process, whose PID can be reused.
    let descriptor = get_security_info(
        file.as_handle(),
        ObjectType::FILE,
        SecurityInformation::OWNER,
    )
    .map_err(io::Error::other)?;
    let owner = descriptor
        .to_sddl(SecurityInformation::OWNER)
        .map_err(io::Error::other)?;
    let foreign = || {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "control pipe server is not owned by the current Windows user",
        )
    };
    // Windows renders some well-known SIDs as aliases, including the built-in Administrator.
    let expected = OwnerDescriptor::from_sddl(&format!("O:{}", user.to_display_string()).into())
        .and_then(|descriptor| descriptor.to_sddl(SecurityInformation::OWNER))
        .map_err(io::Error::other)?;
    if owner != expected {
        return Err(foreign());
    }
    let stream = PipeStream::try_from(OwnedHandle::from(file)).map_err(io::Error::from)?;
    let server = Token::open_process(stream.server_process_id()?, TOKEN_QUERY)
        .and_then(|token| token.user_sid())
        .map_err(io::Error::other)?;
    if server != user {
        return Err(foreign());
    }
    Ok(stream)
}
