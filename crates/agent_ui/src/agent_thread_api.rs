//! Generic local Agent Thread API adapter for Zed.
//!
//! This is the Zed-side host for [`agent_thread_api`]. It exposes the existing
//! native Agent Panel threads over a private local transport (a Unix socket on
//! Unix by default, or TCP when configured or on Windows) and does not know
//! anything about Roost, roles, notifications, or agent orchestration.

mod server {
    use std::{
        cell::RefCell,
        collections::{HashMap, HashSet, VecDeque},
        fs,
        io::{BufRead, BufReader, Read, Write},
        net::{TcpListener, TcpStream},
        path::{Path, PathBuf},
        rc::Rc,
        sync::mpsc,
        time::{Duration, Instant, SystemTime, UNIX_EPOCH},
    };

    #[cfg(unix)]
    use std::{
        io::ErrorKind,
        os::unix::{
            fs::PermissionsExt,
            net::{UnixListener, UnixStream},
        },
    };

    use acp_thread::{AcpThread, AcpThreadEvent, ThreadStatus};
    use agent_client_protocol::v2::schema as acp_v2;
    use agent_settings::AgentSettings;
    use agent_thread_api::{
        ApiRequest, ApiResponse, CreateThreadParams, DiscoveryFile, MAX_EVENT_RECORDS,
        MAX_REQUEST_BYTES, PROTOCOL_VERSION, PromptParams, SubscribeParams, ThreadIdParams,
        ThreadInfo, ThreadState, Transport, methods,
    };
    use anyhow::{Context as _, Result, anyhow, bail};
    use gpui::{App, Context, Entity, Subscription, Task};
    use language::Buffer;
    use project::Project;
    use serde::de::DeserializeOwned;
    use serde_json::{Value, json};
    use settings::Settings as _;
    use workspace::{AppState as WorkspaceAppState, Workspace};

    use crate::{
        Agent, AgentInitialContent, AgentPanel, AgentThreadSource,
        conversation_view::ThreadView,
        thread_metadata_store::{ThreadMetadata, ThreadMetadataStore},
    };

    const MAX_TITLE_BYTES: usize = 200;
    const MAX_PROMPT_BYTES: usize = 256 * 1024;
    const MAX_INSTRUCTIONS_BYTES: usize = 64 * 1024;
    const MAX_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
    const MAX_PROMPT_LEDGER: usize = 256;

    thread_local! {
        static SERVERS: RefCell<HashMap<PathBuf, Rc<ApiState>>> = RefCell::new(HashMap::new());
    }

    pub fn init(cx: &mut App) {
        cx.observe_new(|workspace: &mut Workspace, _window, cx| {
            workspace_opened(workspace, cx);
        })
        .detach();

        cx.observe_global::<settings::SettingsStore>(|cx| {
            if !AgentSettings::get_global(cx).thread_api.enabled {
                return;
            }
            let workspaces = WorkspaceAppState::global(cx)
                .workspace_store
                .read(cx)
                .workspaces()
                .filter_map(|workspace| workspace.upgrade())
                .collect::<Vec<_>>();
            for workspace in workspaces {
                let project = workspace.read(cx).project().clone();
                if let Some(root) = single_workspace_root(&project, cx)
                    && let Err(error) = start_server(&project, root, cx)
                {
                    log::warn!("agent thread api: {error:#}");
                }
            }
        })
        .detach();
    }

    fn workspace_opened(workspace: &mut Workspace, cx: &mut Context<Workspace>) {
        if !AgentSettings::get_global(cx).thread_api.enabled {
            return;
        }
        let project = workspace.project().clone();
        if let Some(root) = single_workspace_root(&project, cx) {
            if let Err(error) = start_server(&project, root, &mut **cx) {
                log::warn!("agent thread api: {error:#}");
            }
            return;
        }

        // Worktrees can arrive after the workspace is created. Poll briefly so
        // the API is available as soon as the project has its single root.
        cx.spawn(async move |_workspace, cx| {
            for _ in 0..600 {
                cx.background_executor()
                    .timer(Duration::from_millis(100))
                    .await;
                let root = cx.update(|cx| single_workspace_root(&project, cx));
                if let Some(root) = root {
                    match cx.update(|cx| start_server(&project, root, cx)) {
                        Ok(()) => break,
                        Err(error) => log::warn!("agent thread api: {error:#}"),
                    }
                }
            }
        })
        .detach();
    }

    struct ApiState {
        workspace_root: PathBuf,
        token: String,
        instance_id: String,
        epoch: String,
        events: RefCell<EventLog>,
        subscriptions: RefCell<HashMap<String, Subscription>>,
        announced_threads: RefCell<HashSet<String>>,
        submissions: RefCell<SubmissionLedger>,
    }

    #[derive(Default)]
    struct EventLog {
        last_sequence: u64,
        records: VecDeque<Value>,
    }

    impl EventLog {
        fn push(&mut self, mut record: Value) -> u64 {
            self.last_sequence = self.last_sequence.saturating_add(1);
            record["sequence"] = json!(self.last_sequence);
            if self.records.len() >= MAX_EVENT_RECORDS {
                self.records.pop_front();
            }
            self.records.push_back(record);
            self.last_sequence
        }
    }

    #[derive(Default)]
    struct SubmissionLedger {
        records: HashMap<String, PromptRecord>,
        order: VecDeque<String>,
    }

    struct PromptRecord {
        params: Value,
        response: Value,
    }

    struct ApiCommand {
        request: ApiRequest,
        response: mpsc::Sender<ApiResponse>,
    }

    struct LiveThread {
        thread_id: String,
        thread: Entity<AcpThread>,
        view: Entity<ThreadView>,
    }

    enum ApiStream {
        #[cfg(unix)]
        Unix(UnixStream),
        Tcp(TcpStream),
    }

    impl ApiStream {
        fn set_read_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
            match self {
                #[cfg(unix)]
                Self::Unix(stream) => stream.set_read_timeout(timeout),
                Self::Tcp(stream) => stream.set_read_timeout(timeout),
            }
        }

        fn set_write_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
            match self {
                #[cfg(unix)]
                Self::Unix(stream) => stream.set_write_timeout(timeout),
                Self::Tcp(stream) => stream.set_write_timeout(timeout),
            }
        }
    }

    impl Read for ApiStream {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            match self {
                #[cfg(unix)]
                Self::Unix(stream) => stream.read(buf),
                Self::Tcp(stream) => stream.read(buf),
            }
        }
    }

    impl Write for ApiStream {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            match self {
                #[cfg(unix)]
                Self::Unix(stream) => stream.write(buf),
                Self::Tcp(stream) => stream.write(buf),
            }
        }

        fn flush(&mut self) -> std::io::Result<()> {
            match self {
                #[cfg(unix)]
                Self::Unix(stream) => stream.flush(),
                Self::Tcp(stream) => stream.flush(),
            }
        }
    }

    enum BoundEndpoint {
        #[cfg(unix)]
        Unix {
            listener: UnixListener,
        },
        Tcp {
            listener: TcpListener,
        },
    }

    impl BoundEndpoint {
        fn spawn_accept_loop(
            self,
            sender: async_channel::Sender<ApiCommand>,
        ) -> std::io::Result<std::thread::JoinHandle<()>> {
            std::thread::Builder::new()
                .name("zed-agent-thread-api".into())
                .spawn(move || {
                    loop {
                        let stream = match &self {
                            #[cfg(unix)]
                            Self::Unix { listener } => match listener.accept() {
                                Ok((stream, _)) => ApiStream::Unix(stream),
                                Err(error) => {
                                    log::warn!("agent thread api listener stopped: {error}");
                                    break;
                                }
                            },
                            Self::Tcp { listener } => match listener.accept() {
                                Ok((stream, _)) => ApiStream::Tcp(stream),
                                Err(error) => {
                                    log::warn!("agent thread api listener stopped: {error}");
                                    break;
                                }
                            },
                        };
                        let sender = sender.clone();
                        std::thread::spawn(move || {
                            if let Err(error) = handle_stream(stream, &sender) {
                                log::debug!("agent thread api request failed: {error:#}");
                            }
                        });
                    }
                })
        }
    }

    fn start_server(project: &Entity<Project>, root: PathBuf, cx: &mut App) -> Result<()> {
        let is_local = project.read(cx).is_local();
        let workspace_root = if is_local {
            // Plain std canonicalize hands back a verbatim `\\?\C:\...` path on
            // Windows, which never compares equal to Worktree::abs_path().
            let canonical = fs::canonicalize(&root)
                .with_context(|| format!("resolve workspace {}", root.display()))?;
            util::paths::SanitizedPath::new(&canonical).to_path_buf()
        } else {
            root
        };
        if SERVERS.with(|servers| servers.borrow().contains_key(&workspace_root)) {
            return Ok(());
        }
        let settings = AgentSettings::get_global(cx).thread_api.clone();
        let discovery_path = match settings.discovery_path.clone() {
            Some(path) => path,
            None => discovery_path_for(
                &workspace_root,
                is_local,
                wsl_distro(project, cx).as_deref(),
            )?,
        };

        // Windows always uses TCP (loopback by default). On Unix, setting
        // `bind_address` opts into TCP instead of the default Unix socket.
        let tcp_bind_address = match (&settings.bind_address, cfg!(windows)) {
            (Some(address), _) => Some(address.clone()),
            (None, true) => Some("127.0.0.1:0".to_string()),
            (None, false) => None,
        };

        let (listener, transport, endpoint, socket_path) = if let Some(address) = tcp_bind_address {
            let listener = TcpListener::bind(&address)
                .with_context(|| format!("bind agent thread api tcp listener {address}"))?;
            let local_address = listener
                .local_addr()
                .context("read agent thread api local address")?;
            let endpoint = match settings.advertise_host.as_deref() {
                Some(host) => format!("{host}:{}", local_address.port()),
                None => local_address.to_string(),
            };
            (
                BoundEndpoint::Tcp { listener },
                Transport::Tcp,
                endpoint,
                None,
            )
        } else {
            #[cfg(unix)]
            {
                let socket_path = settings
                    .socket_path
                    .clone()
                    .unwrap_or_else(|| default_socket_path(&workspace_root));
                let listener = bind_unix_listener(&socket_path)?;
                let endpoint = socket_path.to_string_lossy().into_owned();
                (
                    BoundEndpoint::Unix { listener },
                    Transport::UnixSocket,
                    endpoint,
                    Some(socket_path),
                )
            }
            #[cfg(not(unix))]
            {
                unreachable!("agent thread api always uses TCP on non-Unix platforms")
            }
        };

        let token = uuid::Uuid::new_v4().simple().to_string();
        let instance_id = uuid::Uuid::new_v4().to_string();
        let epoch = uuid::Uuid::new_v4().to_string();
        let state = Rc::new(ApiState {
            workspace_root: workspace_root.clone(),
            token: token.clone(),
            instance_id: instance_id.clone(),
            epoch: epoch.clone(),
            events: RefCell::new(EventLog::default()),
            subscriptions: RefCell::new(HashMap::new()),
            announced_threads: RefCell::new(HashSet::new()),
            submissions: RefCell::new(SubmissionLedger::default()),
        });

        let discovery = DiscoveryFile {
            version: 1,
            protocol_version: PROTOCOL_VERSION,
            transport,
            endpoint,
            socket_path: socket_path.clone(),
            token,
            pid: std::process::id(),
            instance_id,
            workspace: workspace_root.clone(),
        };
        write_discovery_file(&discovery_path, &discovery)?;

        let (sender, receiver) = async_channel::bounded::<ApiCommand>(16);
        if let Err(error) = listener.spawn_accept_loop(sender) {
            let _ = fs::remove_file(&discovery_path);
            if let Some(socket_path) = &socket_path {
                let _ = fs::remove_file(socket_path);
            }
            return Err(anyhow!(
                "could not start agent thread api listener: {error}"
            ));
        }

        SERVERS.with(|servers| {
            servers
                .borrow_mut()
                .insert(workspace_root.clone(), state.clone());
        });

        cx.spawn(async move |cx| {
            while let Ok(command) = receiver.recv().await {
                let responder = command.response;
                let request = command.request;
                let response = cx.update(|cx| handle_request(request, &state, &responder, cx));
                if let Some(response) = response {
                    let _ = responder.send(response);
                }
            }
        })
        .detach();
        Ok(())
    }

    #[cfg(unix)]
    fn bind_unix_listener(socket_path: &Path) -> Result<UnixListener> {
        if let Some(parent) = socket_path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create socket directory {}", parent.display()))?;
        }
        if fs::symlink_metadata(socket_path).is_ok() {
            let stale = UnixStream::connect(socket_path)
                .err()
                .is_some_and(|error| error.kind() == ErrorKind::ConnectionRefused);
            if !stale {
                bail!("socket path {} is already in use", socket_path.display());
            }
            fs::remove_file(socket_path)
                .with_context(|| format!("remove stale socket {}", socket_path.display()))?;
        }
        let listener = UnixListener::bind(socket_path)
            .with_context(|| format!("bind agent thread api socket {}", socket_path.display()))?;
        fs::set_permissions(socket_path, fs::Permissions::from_mode(0o600))
            .with_context(|| format!("set socket permissions {}", socket_path.display()))?;
        Ok(listener)
    }

    fn write_discovery_file(path: &Path, discovery: &DiscoveryFile) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create discovery directory {}", parent.display()))?;
        }
        let temporary = path.with_extension(format!("tmp-{}", std::process::id()));
        let bytes = serde_json::to_vec_pretty(discovery).context("encode discovery file")?;
        fs::write(&temporary, bytes).with_context(|| format!("write {}", temporary.display()))?;
        #[cfg(unix)]
        fs::set_permissions(&temporary, fs::Permissions::from_mode(0o600))?;
        fs::rename(&temporary, path)
            .with_context(|| format!("publish discovery file {}", path.display()))?;
        Ok(())
    }

    #[cfg(unix)]
    fn default_socket_path(workspace_root: &Path) -> PathBuf {
        let directory = std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .filter(|path| path.is_dir())
            .unwrap_or_else(std::env::temp_dir);
        directory.join(format!(
            "zed-agent-thread-api-{}-{:016x}.sock",
            std::process::id(),
            stable_hash(workspace_root)
        ))
    }

    fn discovery_path_for(
        workspace_root: &Path,
        is_local: bool,
        wsl_distro: Option<&str>,
    ) -> Result<PathBuf> {
        if is_local {
            return Ok(workspace_root
                .join(".zed")
                .join(agent_thread_api::DISCOVERY_FILE_NAME));
        }
        // Zed on Windows owns the workspace whose files live in WSL. The client
        // reads the discovery file over the 9p share, so map the remote path to
        // its UNC equivalent instead of writing `C:\home\...`.
        let Some(distro) = wsl_distro else {
            bail!("remote workspace requires agent.thread_api.discovery_path");
        };
        let mut path = PathBuf::from(format!(r"\\wsl.localhost\{distro}"));
        for component in workspace_root.components() {
            if let std::path::Component::Normal(part) = component {
                path.push(part);
            }
        }
        Ok(path
            .join(".zed")
            .join(agent_thread_api::DISCOVERY_FILE_NAME))
    }

    fn wsl_distro(project: &Entity<Project>, cx: &App) -> Option<String> {
        let remote_client = project.read(cx).remote_client()?;
        let remote_client = remote_client.read(cx);
        match remote_client.connection_options() {
            remote::RemoteConnectionOptions::Wsl(options) => Some(options.distro_name.clone()),
            _ => None,
        }
    }

    #[cfg(unix)]
    fn stable_hash(path: &Path) -> u64 {
        let mut hash = 0xcbf29ce484222325_u64;
        for byte in path.as_os_str().to_string_lossy().bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash
    }

    fn handle_stream(
        mut stream: ApiStream,
        sender: &async_channel::Sender<ApiCommand>,
    ) -> Result<()> {
        stream.set_read_timeout(Some(MAX_REQUEST_TIMEOUT))?;
        stream.set_write_timeout(Some(MAX_REQUEST_TIMEOUT))?;

        let response = {
            let mut bytes = Vec::new();
            let mut reader = BufReader::new((&mut stream).take(MAX_REQUEST_BYTES + 1));
            reader.read_until(b'\n', &mut bytes)?;
            match ApiRequest::parse_line(&bytes) {
                Ok(request) => {
                    let request_id = request.request_id.clone();
                    let (response_sender, response_receiver) = mpsc::channel();
                    match sender.try_send(ApiCommand {
                        request,
                        response: response_sender,
                    }) {
                        Ok(()) => response_receiver
                            .recv_timeout(MAX_REQUEST_TIMEOUT)
                            .unwrap_or_else(|_| {
                                ApiResponse::error_code(request_id, "INSTANCE_UNAVAILABLE")
                            }),
                        Err(async_channel::TrySendError::Full(_)) => {
                            ApiResponse::error_code(request_id, "RATE_LIMITED")
                        }
                        Err(async_channel::TrySendError::Closed(_)) => {
                            ApiResponse::error_code(request_id, "INSTANCE_UNAVAILABLE")
                        }
                    }
                }
                Err(code) => ApiResponse::error_code("", code),
            }
        };
        serde_json::to_writer(&mut stream, &response)?;
        stream.write_all(b"\n")?;
        Ok(())
    }

    fn handle_request(
        request: ApiRequest,
        state: &Rc<ApiState>,
        responder: &mpsc::Sender<ApiResponse>,
        cx: &mut App,
    ) -> Option<ApiResponse> {
        if request.token != state.token {
            return Some(ApiResponse::error_code(&request.request_id, "UNAUTHORIZED"));
        }
        ensure_threads_subscribed(state, cx);
        let response = match request.method.as_str() {
            methods::INSTANCE_INFO => ApiResponse::success(
                &request.request_id,
                json!({
                    "instance_id": state.instance_id,
                    "epoch": state.epoch,
                    "protocol_version": PROTOCOL_VERSION,
                    "pid": std::process::id(),
                    "workspace": state.workspace_root,
                    "capabilities": [
                        methods::INSTANCE_INFO,
                        methods::THREADS_LIST,
                        methods::THREADS_GET,
                        methods::THREADS_CREATE,
                        methods::THREADS_PROMPT,
                        methods::THREADS_INTERRUPT,
                        methods::THREADS_ARCHIVE,
                        methods::EVENTS_SUBSCRIBE,
                    ],
                }),
            ),
            methods::THREADS_LIST => list_threads(&request, state, cx),
            methods::THREADS_GET => get_thread(&request, state, cx),
            methods::THREADS_CREATE => create_thread(&request, state, cx),
            methods::THREADS_PROMPT => {
                return prompt_thread(&request, state, responder.clone(), cx);
            }
            methods::THREADS_INTERRUPT => interrupt_thread(&request, state, cx),
            methods::THREADS_ARCHIVE => archive_thread(&request, state, cx),
            methods::EVENTS_SUBSCRIBE => subscribe_events(&request, state),
            _ => ApiResponse::error_code(&request.request_id, "UNSUPPORTED_CAPABILITY"),
        };
        Some(response)
    }

    fn parse_params<T: DeserializeOwned>(
        request: &ApiRequest,
    ) -> std::result::Result<T, ApiResponse> {
        serde_json::from_value(request.params.clone())
            .map_err(|_| ApiResponse::error_code(&request.request_id, "INVALID_REQUEST"))
    }

    fn list_threads(request: &ApiRequest, state: &ApiState, cx: &mut App) -> ApiResponse {
        let live = live_threads(&state.workspace_root, cx);
        let live_by_id = live
            .iter()
            .map(|thread| (thread.thread_id.as_str(), thread))
            .collect::<HashMap<_, _>>();
        let mut seen = HashSet::new();
        let mut threads = Vec::new();
        let last_sequence = state.events.borrow().last_sequence;

        if let Some(store) = ThreadMetadataStore::try_global(cx) {
            let store = store.read(cx);
            for metadata in store
                .entries()
                .filter(|metadata| metadata.references_folder_path(&state.workspace_root))
            {
                let thread_id = metadata.thread_id.to_key_string();
                if let Some(live) = live_by_id.get(thread_id.as_str()) {
                    threads.push(live_thread_info(live, Some(metadata), state, cx));
                } else {
                    threads.push(closed_thread_info(metadata, last_sequence));
                }
                seen.insert(thread_id);
            }
        }
        for thread in &live {
            if seen.insert(thread.thread_id.clone()) {
                threads.push(live_thread_info(thread, None, state, cx));
            }
        }
        threads.sort_by(|left, right| left.thread_id.cmp(&right.thread_id));
        ApiResponse::success(
            &request.request_id,
            json!({
                "instance_id": state.instance_id,
                "epoch": state.epoch,
                "threads": threads,
            }),
        )
    }

    fn get_thread(request: &ApiRequest, state: &ApiState, cx: &mut App) -> ApiResponse {
        let params: ThreadIdParams = match parse_params(request) {
            Ok(params) => params,
            Err(response) => return response,
        };
        let last_sequence = state.events.borrow().last_sequence;
        if let Some(thread) = find_live_thread(&state.workspace_root, &params.thread_id, cx) {
            let metadata =
                find_metadata(&state.workspace_root, Some(&thread), &params.thread_id, cx);
            let info = live_thread_info(&thread, metadata.as_ref(), state, cx);
            return ApiResponse::success(
                &request.request_id,
                json!({ "instance_id": state.instance_id, "epoch": state.epoch, "thread": info }),
            );
        }
        if let Some(metadata) = find_metadata(&state.workspace_root, None, &params.thread_id, cx) {
            let info = closed_thread_info(&metadata, last_sequence);
            return ApiResponse::success(
                &request.request_id,
                json!({ "instance_id": state.instance_id, "epoch": state.epoch, "thread": info }),
            );
        }
        ApiResponse::error_code(&request.request_id, "THREAD_NOT_FOUND")
    }

    fn create_thread(request: &ApiRequest, state: &Rc<ApiState>, cx: &mut App) -> ApiResponse {
        let params: CreateThreadParams = match parse_params(request) {
            Ok(params) => params,
            Err(response) => return response,
        };
        let title = match params.title.as_deref().map(str::trim) {
            None | Some("") => None,
            Some(title) if title.len() <= MAX_TITLE_BYTES => Some(title.to_string()),
            Some(_) => return ApiResponse::error_code(&request.request_id, "INVALID_REQUEST"),
        };
        let agent_id = params
            .agent
            .as_deref()
            .map(str::trim)
            .filter(|agent| !agent.is_empty() && agent.len() <= 128)
            .unwrap_or(agent::ZED_AGENT_ID.as_ref())
            .to_string();
        let Some(workspace) = workspace_for_root(&state.workspace_root, cx) else {
            return ApiResponse::error_code(&request.request_id, "INSTANCE_UNAVAILABLE");
        };
        let Some(panel) = workspace.read(cx).panel::<AgentPanel>(cx) else {
            return ApiResponse::error_code(&request.request_id, "INSTANCE_UNAVAILABLE");
        };
        let agent = if agent_id == agent::ZED_AGENT_ID.as_ref() {
            Agent::NativeAgent
        } else {
            let known = workspace
                .read(cx)
                .project()
                .read(cx)
                .agent_server_store()
                .read(cx)
                .external_agents()
                .any(|known| known.as_ref() == agent_id);
            if !known {
                return ApiResponse::error_code(&request.request_id, "INVALID_REQUEST");
            }
            Agent::Custom {
                id: project::AgentId::new(agent_id),
            }
        };

        let instructions = params
            .instructions
            .as_deref()
            .map(str::trim)
            .filter(|instructions| !instructions.is_empty());
        if instructions.is_some_and(|instructions| instructions.len() > MAX_INSTRUCTIONS_BYTES) {
            return ApiResponse::error_code(&request.request_id, "INVALID_REQUEST");
        }
        let initial_prompt = params
            .initial_prompt
            .as_deref()
            .map(str::trim)
            .filter(|prompt| !prompt.is_empty());
        if initial_prompt.is_some_and(|prompt| prompt.len() > MAX_PROMPT_BYTES) {
            return ApiResponse::error_code(&request.request_id, "INVALID_REQUEST");
        }
        let mut seeded = String::new();
        if let Some(instructions) = instructions {
            seeded.push_str(instructions);
        }
        if let Some(prompt) = initial_prompt {
            if !seeded.is_empty() {
                seeded.push_str("\n\n");
            }
            seeded.push_str(prompt);
        }
        let initial_content = (!seeded.is_empty()).then(|| AgentInitialContent::ContentBlock {
            blocks: vec![acp_v2::ContentBlock::Text(acp_v2::TextContent::new(seeded))],
            auto_submit: initial_prompt.is_some(),
        });
        let model = params.model.filter(|model| !model.trim().is_empty());

        let created = cx.with_window(panel.entity_id(), |window, cx| {
            panel.update(cx, |panel, cx| {
                panel.create_thread_with_options(
                    crate::agent_panel::CreateThreadOptions {
                        title: title.map(Into::into),
                        initial_content,
                        agent: Some(agent),
                        model,
                        work_dirs: None,
                    },
                    AgentThreadSource::AgentPanel,
                    window,
                    cx,
                )
            })
        });
        let Some(thread_id) = created else {
            return ApiResponse::error_code(&request.request_id, "INSTANCE_UNAVAILABLE");
        };
        let public_id = thread_id.to_key_string();
        if !state
            .announced_threads
            .borrow_mut()
            .insert(public_id.clone())
        {
            // Already announced; no duplicate event.
        } else {
            record_event(
                state,
                json!({
                    "kind": "thread.created",
                    "thread_id": public_id,
                    "state": ThreadState::Idle.as_str(),
                    "timestamp_ms": now_ms(),
                }),
            );
        }
        ApiResponse::success(
            &request.request_id,
            json!({ "thread_id": public_id, "outcome": "created" }),
        )
    }

    fn prompt_thread(
        request: &ApiRequest,
        state: &Rc<ApiState>,
        responder: mpsc::Sender<ApiResponse>,
        cx: &mut App,
    ) -> Option<ApiResponse> {
        let params: PromptParams = match parse_params(request) {
            Ok(params) => params,
            Err(response) => return Some(response),
        };
        let text = params.text.trim();
        if text.is_empty() || text.len() > MAX_PROMPT_BYTES {
            return Some(ApiResponse::error_code(
                &request.request_id,
                "INVALID_REQUEST",
            ));
        }

        if let Some(record) = state.submissions.borrow().records.get(&request.request_id) {
            if record.params != request.params {
                return Some(ApiResponse::error_code(
                    &request.request_id,
                    "REQUEST_CONFLICT",
                ));
            }
            return Some(ApiResponse::success(
                &request.request_id,
                record.response.clone(),
            ));
        }
        if state.submissions.borrow().records.len() >= MAX_PROMPT_LEDGER {
            return Some(ApiResponse::error_code(&request.request_id, "RATE_LIMITED"));
        }

        let Some(live) = find_live_thread(&state.workspace_root, &params.thread_id, cx) else {
            let archived = find_metadata(&state.workspace_root, None, &params.thread_id, cx)
                .is_some_and(|metadata| metadata.archived);
            return Some(ApiResponse::error_code(
                &request.request_id,
                if archived {
                    "THREAD_ARCHIVED"
                } else {
                    "THREAD_UNAVAILABLE"
                },
            ));
        };
        let can_send_now = {
            let thread = live.thread.read(cx);
            let view = live.view.read(cx);
            thread.status() == ThreadStatus::Idle
                && !view.has_queued_messages()
                && !view.is_loading_contents
        };
        let content = vec![acp_v2::ContentBlock::Text(acp_v2::TextContent::new(text))];
        let sent = cx.with_window(live.view.entity_id(), |window, cx| {
            live.view.update(cx, |view, cx| {
                if can_send_now {
                    view.send_content(
                        Task::ready(Ok(Some((content, Vec::<Entity<Buffer>>::new())))),
                        false,
                        window,
                        cx,
                    );
                } else {
                    view.add_to_queue(content, Vec::new(), window, cx);
                }
            })
        });
        if sent.is_none() {
            return Some(ApiResponse::error_code(
                &request.request_id,
                "INSTANCE_UNAVAILABLE",
            ));
        }

        let outcome = if can_send_now { "accepted" } else { "queued" };
        let response = json!({
            "thread_id": live.thread_id,
            "outcome": outcome,
            "queued": !can_send_now,
            "turn_id": live.thread.read(cx).current_turn_id(),
        });
        record_prompt_submission(state, request, &response);

        if !can_send_now {
            return Some(ApiResponse::success(&request.request_id, response));
        }

        // send_content() starts the turn on the next executor tick, so the id
        // isn't readable yet. Wait for it instead of handing back null.
        let request_id = request.request_id.clone();
        let thread = live.thread.clone();
        let state = state.clone();
        cx.spawn(async move |cx| {
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut turn_id = None;
            loop {
                let current = cx.update(|cx| thread.read(cx).current_turn_id());
                if current.is_some() || Instant::now() >= deadline {
                    turn_id = current;
                    break;
                }
                cx.background_executor()
                    .timer(Duration::from_millis(10))
                    .await;
            }
            let mut response = response;
            if let Some(turn_id) = turn_id {
                response["turn_id"] = json!(turn_id);
                if let Some(record) = state.submissions.borrow_mut().records.get_mut(&request_id) {
                    record.response = response.clone();
                }
            }
            let _ = responder.send(ApiResponse::success(request_id, response));
        })
        .detach();
        None
    }

    fn record_prompt_submission(state: &Rc<ApiState>, request: &ApiRequest, response: &Value) {
        let mut ledger = state.submissions.borrow_mut();
        ledger.records.insert(
            request.request_id.clone(),
            PromptRecord {
                params: request.params.clone(),
                response: response.clone(),
            },
        );
        ledger.order.push_back(request.request_id.clone());
        while ledger.order.len() > MAX_PROMPT_LEDGER {
            if let Some(oldest) = ledger.order.pop_front() {
                ledger.records.remove(&oldest);
            }
        }
    }

    fn interrupt_thread(request: &ApiRequest, state: &ApiState, cx: &mut App) -> ApiResponse {
        let params: ThreadIdParams = match parse_params(request) {
            Ok(params) => params,
            Err(response) => return response,
        };
        let Some(live) = find_live_thread(&state.workspace_root, &params.thread_id, cx) else {
            return ApiResponse::error_code(&request.request_id, "THREAD_NOT_FOUND");
        };
        live.view.update(cx, |view, cx| view.cancel_generation(cx));
        ApiResponse::success(
            &request.request_id,
            json!({ "thread_id": live.thread_id, "outcome": "interrupt_requested" }),
        )
    }

    fn archive_thread(request: &ApiRequest, state: &ApiState, cx: &mut App) -> ApiResponse {
        let params: ThreadIdParams = match parse_params(request) {
            Ok(params) => params,
            Err(response) => return response,
        };
        let Some(metadata) = find_metadata(&state.workspace_root, None, &params.thread_id, cx)
        else {
            return ApiResponse::error_code(&request.request_id, "THREAD_NOT_FOUND");
        };
        let thread_id = metadata.thread_id.to_key_string();
        ThreadMetadataStore::global(cx).update(cx, |store, cx| {
            store.archive(metadata.thread_id, None, cx);
        });
        ApiResponse::success(
            &request.request_id,
            json!({ "thread_id": thread_id, "archived": true }),
        )
    }

    fn subscribe_events(request: &ApiRequest, state: &ApiState) -> ApiResponse {
        let params: SubscribeParams = match parse_params(request) {
            Ok(params) => params,
            Err(response) => return response,
        };
        let after_sequence = params.after_sequence.unwrap_or(0);
        let limit = params
            .limit
            .map(|limit| limit as usize)
            .unwrap_or(200)
            .clamp(1, MAX_EVENT_RECORDS);
        let log = state.events.borrow();
        let last_sequence = log.last_sequence;
        let mut resync_required = after_sequence > last_sequence;
        if let Some(first) = log.records.front() {
            if after_sequence.saturating_add(1) < first["sequence"].as_u64().unwrap_or(0) {
                resync_required = true;
            }
        }
        let events = if resync_required {
            Vec::new()
        } else {
            log.records
                .iter()
                .filter(|record| {
                    record["sequence"]
                        .as_u64()
                        .is_some_and(|sequence| sequence > after_sequence)
                })
                .filter(|record| {
                    params
                        .thread_id
                        .as_deref()
                        .is_none_or(|thread_id| record["thread_id"].as_str() == Some(thread_id))
                })
                .take(limit)
                .cloned()
                .collect()
        };
        ApiResponse::success(
            &request.request_id,
            json!({
                "instance_id": state.instance_id,
                "epoch": state.epoch,
                "last_sequence": last_sequence,
                "resync_required": resync_required,
                "events": events,
            }),
        )
    }

    fn ensure_threads_subscribed(state: &Rc<ApiState>, cx: &mut App) {
        for live in live_threads(&state.workspace_root, cx) {
            let session_id = live.thread.read(cx).session_id().to_string();
            agent::register_thread_alias(session_id, live.thread_id.clone());
            if !state.subscriptions.borrow().contains_key(&live.thread_id) {
                let event_state = state.clone();
                let event_thread_id = live.thread_id.clone();
                let subscription =
                    cx.subscribe(&live.thread, move |thread, event: &AcpThreadEvent, cx| {
                        let Some((kind, stop_reason)) = event_summary(event) else {
                            return;
                        };
                        let thread = thread.read(cx);
                        let state_value = thread_state_from_thread(thread);
                        let mut record = json!({
                            "kind": kind,
                            "thread_id": event_thread_id,
                            "state": state_value.as_str(),
                            "turn_id": thread.current_turn_id(),
                            "timestamp_ms": now_ms(),
                        });
                        if let Some(stop_reason) = stop_reason {
                            record["stop_reason"] = json!(stop_reason);
                        }
                        record_event(&event_state, record);
                    });
                state
                    .subscriptions
                    .borrow_mut()
                    .insert(live.thread_id.clone(), subscription);
            }
            if state
                .announced_threads
                .borrow_mut()
                .insert(live.thread_id.clone())
            {
                record_event(
                    state,
                    json!({
                        "kind": "thread.created",
                        "thread_id": live.thread_id,
                        "state": thread_state_from_thread(live.thread.read(cx)).as_str(),
                        "timestamp_ms": now_ms(),
                    }),
                );
            }
        }
    }

    fn record_event(state: &ApiState, record: Value) {
        state.events.borrow_mut().push(record);
    }

    fn event_summary(event: &AcpThreadEvent) -> Option<(&'static str, Option<&'static str>)> {
        match event {
            AcpThreadEvent::StatusChanged => Some(("thread.state_changed", None)),
            AcpThreadEvent::Stopped { stop_reason, .. } => {
                let (kind, name) = match stop_reason {
                    Some(acp_v2::StopReason::EndTurn) => ("turn.completed", "end_turn"),
                    Some(acp_v2::StopReason::Cancelled) => ("turn.cancelled", "cancelled"),
                    Some(acp_v2::StopReason::MaxTokens) => ("turn.completed", "max_tokens"),
                    Some(acp_v2::StopReason::MaxTurnRequests) => {
                        ("turn.completed", "max_turn_requests")
                    }
                    Some(acp_v2::StopReason::Refusal) => ("turn.failed", "refusal"),
                    Some(acp_v2::StopReason::Error(_)) => ("turn.failed", "error"),
                    Some(_) => ("turn.completed", "other"),
                    None => ("turn.completed", "unknown"),
                };
                Some((kind, Some(name)))
            }
            AcpThreadEvent::Error => Some(("turn.failed", Some("error"))),
            AcpThreadEvent::ConnectionLost => Some(("thread.closed", None)),
            _ => None,
        }
    }

    fn live_threads(workspace_root: &Path, cx: &App) -> Vec<LiveThread> {
        let Some(workspace) = workspace_for_root(workspace_root, cx) else {
            return Vec::new();
        };
        let Some(panel) = workspace.read(cx).panel::<AgentPanel>(cx) else {
            return Vec::new();
        };
        let mut live = Vec::new();
        for conversation in panel.read(cx).conversation_views() {
            let (thread_id, thread, view) = {
                let conversation = conversation.read(cx);
                let Some(view) = conversation.root_thread_view() else {
                    continue;
                };
                let Some(thread) = conversation.root_thread(cx) else {
                    continue;
                };
                (conversation.thread_id.to_key_string(), thread, view)
            };
            live.push(LiveThread {
                thread_id,
                thread,
                view,
            });
        }
        live
    }

    fn find_live_thread(workspace_root: &Path, thread_id: &str, cx: &App) -> Option<LiveThread> {
        live_threads(workspace_root, cx).into_iter().find(|live| {
            live.thread_id == thread_id
                || live.thread.read(cx).session_id().to_string() == thread_id
        })
    }

    fn find_metadata(
        workspace_root: &Path,
        live: Option<&LiveThread>,
        thread_id: &str,
        cx: &App,
    ) -> Option<ThreadMetadata> {
        let store = ThreadMetadataStore::try_global(cx)?;
        let store = store.read(cx);
        if let Some(live) = live {
            let session_id = live.thread.read(cx).session_id().clone();
            if let Some(metadata) = store.entry_by_session(&session_id) {
                return Some(metadata.clone());
            }
        }
        store
            .entries()
            .find(|metadata| {
                metadata.references_folder_path(workspace_root)
                    && (metadata.thread_id.to_key_string() == thread_id
                        || metadata
                            .session_id
                            .as_ref()
                            .is_some_and(|session_id| session_id.to_string() == thread_id))
            })
            .cloned()
    }

    fn workspace_for_root(workspace_root: &Path, cx: &App) -> Option<Entity<Workspace>> {
        WorkspaceAppState::global(cx)
            .workspace_store
            .read(cx)
            .workspaces()
            .filter_map(|workspace| workspace.upgrade())
            .find(|workspace| {
                single_workspace_root(workspace.read(cx).project(), cx).as_deref()
                    == Some(workspace_root)
            })
    }

    fn single_workspace_root(project: &Entity<Project>, cx: &App) -> Option<PathBuf> {
        let project = project.read(cx);
        let mut roots = project.visible_worktrees(cx);
        let root = roots.next()?.read(cx).abs_path();
        roots.next().is_none().then(|| root.to_path_buf())
    }

    fn thread_state_from_thread(thread: &AcpThread) -> ThreadState {
        if thread.pending_permission_requests().next().is_some() {
            return ThreadState::AwaitingConfirmation;
        }
        match thread.status() {
            ThreadStatus::Idle => {
                if thread.had_error() {
                    ThreadState::Failed
                } else {
                    ThreadState::Idle
                }
            }
            ThreadStatus::Generating => ThreadState::Running,
            ThreadStatus::Unconfirmed => ThreadState::Unconfirmed,
        }
    }

    fn thread_state_from_view(thread: &AcpThread, view: &ThreadView) -> ThreadState {
        if view.is_loading_contents {
            return ThreadState::Running;
        }
        thread_state_from_thread(thread)
    }

    fn live_thread_info(
        live: &LiveThread,
        metadata: Option<&ThreadMetadata>,
        state: &ApiState,
        cx: &App,
    ) -> ThreadInfo {
        let thread = live.thread.read(cx);
        let view = live.view.read(cx);
        ThreadInfo {
            thread_id: live.thread_id.clone(),
            session_id: Some(thread.session_id().to_string()),
            title: metadata
                .and_then(|metadata| metadata.title())
                .or_else(|| thread.title())
                .map(|title| title.to_string()),
            state: thread_state_from_view(thread, view),
            turn_id: thread.current_turn_id(),
            archived: metadata.is_some_and(|metadata| metadata.archived),
            agent: Some(view.agent_id.to_string()),
            entry_count: Some(thread.entries().len()),
            last_sequence: state.events.borrow().last_sequence,
        }
    }

    fn closed_thread_info(metadata: &ThreadMetadata, last_sequence: u64) -> ThreadInfo {
        ThreadInfo {
            thread_id: metadata.thread_id.to_key_string(),
            session_id: metadata
                .session_id
                .as_ref()
                .map(|session_id| session_id.to_string()),
            title: metadata.title().map(|title| title.to_string()),
            state: ThreadState::Closed,
            turn_id: None,
            archived: metadata.archived,
            agent: Some(metadata.agent_id.to_string()),
            entry_count: None,
            last_sequence,
        }
    }

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .map(|elapsed| elapsed.as_millis() as u64)
            .unwrap_or(0)
    }
}

pub use server::init;
