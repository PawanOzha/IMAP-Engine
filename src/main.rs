use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use anyhow::{Context, Result, bail};
use tracing::{info, warn, error, debug};
use tokio::net::TcpStream;
use tokio::signal;
use tokio::sync::RwLock;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_util::compat::TokioAsyncReadCompatExt;
use mailparse::MailHeaderMap;
use async_imap::Client;
use futures::StreamExt; // CRITICAL: Import for .next() on streams

// Constants
const MAX_RETRY_ATTEMPTS: u32 = 5;
const INITIAL_BACKOFF_SECS: u64 = 5;
const MAX_BACKOFF_SECS: u64 = 300; // 5 minutes
const IDLE_TIMEOUT_SECS: u64 = 1740; // 29 minutes (IMAP IDLE limit is 30min)
const STATE_FILE: &str = "imap_state.json";
const HEADER_SIZE_LIMIT: usize = 100_000; // 100KB max header size

// Message metadata structure
#[derive(Debug, Clone, Serialize, Deserialize)]
struct MessageMetadata {
    uid: u32,
    subject: String,
    from: String,
    date: String,
    seen: bool,
    message_id: String,
}

// Folder state structure
#[derive(Debug, Clone, Serialize, Deserialize)]
struct FolderState {
    folder_name: String,
    uidvalidity: u32,
    highest_uid: u32,
    messages: HashMap<u32, MessageMetadata>,
    last_sync: String,
}

impl FolderState {
    fn new(folder_name: String, uidvalidity: u32) -> Self {
        Self {
            folder_name,
            uidvalidity,
            highest_uid: 0,
            messages: HashMap::new(),
            last_sync: chrono::Utc::now().to_rfc3339(),
        }
    }
}

// Engine state structure with thread-safe access
#[derive(Debug, Clone, Serialize, Deserialize)]
struct EngineState {
    folders: HashMap<String, FolderState>,
}

impl EngineState {
    fn new() -> Self {
        Self {
            folders: HashMap::new(),
        }
    }

    fn load() -> Result<Self> {
        if Path::new(STATE_FILE).exists() {
            let data = fs::read_to_string(STATE_FILE)
                .context("Failed to read state file")?;
            serde_json::from_str(&data)
                .context("Failed to parse state file")
        } else {
            info!("No existing state file found, starting fresh");
            Ok(Self::new())
        }
    }

    fn save(&self) -> Result<()> {
        let json = serde_json::to_string_pretty(&self)
            .context("Failed to serialize state")?;
        
        // Atomic write: write to temp file then rename
        let temp_file = format!("{}.tmp", STATE_FILE);
        fs::write(&temp_file, json)
            .context("Failed to write temp state file")?;
        fs::rename(&temp_file, STATE_FILE)
            .context("Failed to rename state file")?;
        
        Ok(())
    }
}

// Backoff strategy for retries
struct ExponentialBackoff {
    attempt: u32,
    max_attempts: u32,
}

impl ExponentialBackoff {
    fn new(max_attempts: u32) -> Self {
        Self {
            attempt: 0,
            max_attempts,
        }
    }

    fn next_delay(&mut self) -> Option<Duration> {
        if self.attempt >= self.max_attempts {
            return None;
        }
        
        let delay_secs = std::cmp::min(
            INITIAL_BACKOFF_SECS * 2_u64.pow(self.attempt),
            MAX_BACKOFF_SECS,
        );
        
        self.attempt += 1;
        Some(Duration::from_secs(delay_secs))
    }

    fn reset(&mut self) {
        self.attempt = 0;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing with better formatting
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_target(false)
        .with_thread_ids(false)
        .init();

    // Load environment variables
    dotenv::dotenv().ok();
    
    let domain = std::env::var("IMAP_SERVER")
        .context("IMAP_SERVER not set in environment")?;
    let port: u16 = std::env::var("IMAP_PORT")
        .context("IMAP_PORT not set")?
        .parse()
        .context("IMAP_PORT must be a valid port number")?;
    let email = std::env::var("EMAIL")
        .context("EMAIL not set in environment")?;
    let password = std::env::var("PASSWORD")
        .context("PASSWORD not set in environment")?;
    
    info!("🚀 Production IMAP Sync Engine Started");
    info!("📧 Account: {}", email);
    info!("🔗 Server: {}:{}", domain, port);
    
    // Load or create engine state with thread-safe wrapper
    let engine_state = Arc::new(RwLock::new(
        EngineState::load().context("Failed to load engine state")?
    ));
    
    {
        let state = engine_state.read().await;
        info!("✓ Loaded engine state ({} folders tracked)", state.folders.len());
    }
    
    // Setup graceful shutdown signal
    let shutdown_flag = Arc::new(tokio::sync::Notify::new());
    let shutdown_flag_clone = Arc::clone(&shutdown_flag);
    
    // Spawn shutdown handler
    tokio::spawn(async move {
        setup_shutdown_handler().await;
        shutdown_flag_clone.notify_waiters();
    });
    
    // Retry loop with exponential backoff
    let mut backoff = ExponentialBackoff::new(MAX_RETRY_ATTEMPTS);
    
    loop {
        tokio::select! {
            _ = shutdown_flag.notified() => {
                info!("🛑 Shutdown signal received");
                break;
            }
            result = run_sync_engine(&domain, port, &email, &password, Arc::clone(&engine_state)) => {
                match result {
                    Ok(_) => {
                        info!("✓ Connection closed cleanly");
                        backoff.reset();
                    }
                    Err(e) => {
                        error!("❌ Sync error: {:#}", e);
                        
                        if let Some(delay) = backoff.next_delay() {
                            warn!("⏳ Retrying in {:?} (attempt {}/{})", 
                                delay, backoff.attempt, backoff.max_attempts);
                            
                            tokio::select! {
                                _ = shutdown_flag.notified() => {
                                    info!("🛑 Shutdown during retry wait");
                                    break;
                                }
                                _ = tokio::time::sleep(delay) => {}
                            }
                        } else {
                            error!("💥 Max retry attempts reached, giving up");
                            bail!("Failed after {} attempts", MAX_RETRY_ATTEMPTS);
                        }
                    }
                }
            }
        }
    }
    
    // Save final state
    info!("💾 Saving final state...");
    engine_state.read().await.save()?;
    info!("✓ Shutdown complete");
    
    Ok(())
}

// Setup graceful shutdown handler
async fn setup_shutdown_handler() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {
            info!("Received Ctrl+C");
        },
        _ = terminate => {
            info!("Received SIGTERM");
        },
    }
}

async fn run_sync_engine(
    domain: &str,
    port: u16,
    email: &str,
    password: &str,
    engine_state: Arc<RwLock<EngineState>>,
) -> Result<()> {
    // Create TCP connection with timeout
    let addr = format!("{}:{}", domain, port);
    let tcp_stream = tokio::time::timeout(
        Duration::from_secs(30),
        TcpStream::connect(&addr)
    )
    .await
    .context("Connection timeout")?
    .context("Failed to connect to server")?;
    
    // Configure TCP keep-alive
    let socket = socket2::Socket::from(tcp_stream.into_std()?);
    socket.set_keepalive(true)?;
    let tcp_stream = TcpStream::from_std(socket.into())?;
    
    debug!("✓ TCP connection established");
    
    // Build rustls ClientConfig with system root certificates
    let mut root_store = RootCertStore::empty();
    
    let native_certs = rustls_native_certs::load_native_certs()
        .context("Failed to load native certificates")?;
    
    for cert in native_certs {
        if let Err(e) = root_store.add(cert) {
            warn!("Failed to add certificate: {:?}", e);
        }
    }
    
    if root_store.is_empty() {
        bail!("No valid root certificates found");
    }
    
    let config = ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();
    
    let connector = TlsConnector::from(Arc::new(config));
    
    // Create ServerName for TLS
    let server_name = tokio_rustls::rustls::pki_types::ServerName::try_from(domain.to_string())
        .map_err(|_| anyhow::anyhow!("Invalid DNS name"))?;
    
    // Establish TLS connection with timeout
    let tls_stream = tokio::time::timeout(
        Duration::from_secs(30),
        connector.connect(server_name, tcp_stream)
    )
    .await
    .context("TLS handshake timeout")?
    .context("Failed to establish TLS connection")?;
    
    debug!("✓ TLS connection established");
    
    // Convert tokio stream to futures-io compatible stream
    let compat_stream = tls_stream.compat();
    
    // Create IMAP client
    let mut client = Client::new(compat_stream);
    
    // Read server greeting with timeout
    let _greeting = tokio::time::timeout(
        Duration::from_secs(10),
        client.read_response()
    )
    .await
    .context("Server greeting timeout")?
    .context("Failed to read server greeting")?;
    
    // Login with timeout
    let mut session = tokio::time::timeout(
        Duration::from_secs(30),
        client.login(email, password)
    )
    .await
    .context("Login timeout")?
    .map_err(|e| anyhow::anyhow!("Login failed: {:?}", e.0))?;
    
    info!("✓ Logged in successfully");
    
    // Initial sync for INBOX
    sync_folder(&mut session, Arc::clone(&engine_state), "INBOX").await?;
    
    info!("⏳ Entering IDLE mode for real-time monitoring...");
    
    // Monitor INBOX in real-time using IDLE
    session.select("INBOX").await?;
    
    loop {
        // Start IDLE - this moves the session into the idle handle
        let mut idle = session.idle();
        
        tokio::time::timeout(
            Duration::from_secs(10),
            idle.init()
        )
        .await
        .context("IDLE init timeout")?
        .context("Failed to initialize IDLE")?;
        
        debug!("💤 IDLE mode active");
        
        // Wait for changes with timeout (29 minutes per RFC 2177)
        // idle.wait() returns (Future, InterruptHandle)
        let (idle_wait, _interrupt) = idle.wait();
        
        let idle_result = tokio::time::timeout(
            Duration::from_secs(IDLE_TIMEOUT_SECS),
            idle_wait
        )
        .await;
        
        // Get session back from idle handle
        session = match idle_result {
            Ok(wait_result) => {
                // wait returns IdleResponse wrapped in Result
                match wait_result {
                    Ok(response) => {
                        info!("🔔 IDLE event: {:?}", response);
                        // Done is called automatically, get session back
                        idle.done()
                            .await
                            .context("Failed to exit IDLE after event")?
                    }
                    Err(e) => {
                        error!("IDLE wait error: {}", e);
                        bail!("IDLE failed: {}", e);
                    }
                }
            }
            Err(_) => {
                // Timeout - need to exit IDLE manually
                debug!("⏰ IDLE timeout (29min), re-entering");
                idle.done()
                    .await
                    .context("Failed to exit IDLE on timeout")?
            }
        };
        
        // Re-sync folder after any change or timeout
        sync_folder(&mut session, Arc::clone(&engine_state), "INBOX").await?;
    }
}

async fn sync_folder(
    session: &mut async_imap::Session<tokio_util::compat::Compat<tokio_rustls::client::TlsStream<TcpStream>>>,
    engine_state: Arc<RwLock<EngineState>>,
    folder_name: &str,
) -> Result<()> {
    info!("📂 Syncing folder: {}", folder_name);
    
    // Select the folder with timeout
    let mailbox = tokio::time::timeout(
        Duration::from_secs(30),
        session.select(folder_name)
    )
    .await
    .context("SELECT timeout")?
    .context("Failed to select folder")?;
    
    let current_uidvalidity = mailbox.uid_validity
        .ok_or_else(|| anyhow::anyhow!("Mailbox missing UIDVALIDITY"))?;
    let total_messages = mailbox.exists;
    
    debug!("   UIDVALIDITY: {}, Total messages: {}", current_uidvalidity, total_messages);
    
    // Lock state for reading/writing
    let mut state = engine_state.write().await;
    
    // Get or create folder state
    let folder_state = state.folders
        .entry(folder_name.to_string())
        .or_insert_with(|| FolderState::new(folder_name.to_string(), current_uidvalidity));
    
    // Check if UIDVALIDITY changed (folder was recreated)
    if folder_state.uidvalidity != current_uidvalidity {
        warn!("   ⚠️  UIDVALIDITY changed! Resetting folder state...");
        *folder_state = FolderState::new(folder_name.to_string(), current_uidvalidity);
    }
    
    // Fetch new messages
    if total_messages > 0 {
        let fetch_range = if folder_state.highest_uid == 0 {
            "1:*".to_string()
        } else {
            format!("{}:*", folder_state.highest_uid + 1)
        };
        
        debug!("   Fetching range: {}", fetch_range);
        
        let mut messages = tokio::time::timeout(
            Duration::from_secs(60),
            session.uid_fetch(&fetch_range, "(UID FLAGS RFC822.HEADER)")
        )
        .await
        .context("FETCH timeout")?
        .context("Failed to fetch messages")?;
        
        let mut new_messages = 0;
        let mut updated_messages = 0;
        
        // Use StreamExt::next() to iterate over messages
        while let Some(fetch_result) = messages.next().await {
            let msg = fetch_result.context("Failed to parse FETCH response")?;
            let uid = msg.uid.ok_or_else(|| anyhow::anyhow!("Message missing UID"))?;
            
            // Parse flags - flags() returns an iterator, not a Vec
            let flags: Vec<_> = msg.flags().collect();
            let seen = flags.iter().any(|f| matches!(f, async_imap::types::Flag::Seen));
            
            // Parse header with size limit
            let (subject, from, date, message_id) = if let Some(header) = msg.header() {
                if header.len() > HEADER_SIZE_LIMIT {
                    warn!("   ⚠️  UID {} header too large ({} bytes), skipping", uid, header.len());
                    (String::new(), String::new(), String::new(), String::new())
                } else {
                    parse_header_safe(header)?
                }
            } else {
                (String::new(), String::new(), String::new(), String::new())
            };
            
            let metadata = MessageMetadata {
                uid,
                subject: subject.clone(),
                from: from.clone(),
                date,
                seen,
                message_id,
            };
            
            // Check if new or updated
            if folder_state.messages.contains_key(&uid) {
                updated_messages += 1;
            } else {
                new_messages += 1;
                info!("   📧 NEW: UID {} - {}", uid, truncate_string(&subject, 60));
            }
            
            folder_state.messages.insert(uid, metadata);
            
            // Update highest UID
            if uid > folder_state.highest_uid {
                folder_state.highest_uid = uid;
            }
        }
        
        info!("   ✓ New: {}, Updated: {}", new_messages, updated_messages);
        debug!("   ✓ Highest UID: {}, Cached: {}", folder_state.highest_uid, folder_state.messages.len());
    }
    
    // Update last sync time
    folder_state.last_sync = chrono::Utc::now().to_rfc3339();
    
    // Save state (release lock first)
    state.save().context("Failed to save state")?;
    debug!("   ✓ State saved");
    
    Ok(())
}

// Safe header parsing with fallback
fn parse_header_safe(header: &[u8]) -> Result<(String, String, String, String)> {
    match mailparse::parse_mail(header) {
        Ok(parsed) => {
            let subject = parsed.headers.get_first_value("Subject").unwrap_or_default();
            let from = parsed.headers.get_first_value("From").unwrap_or_default();
            let date = parsed.headers.get_first_value("Date").unwrap_or_default();
            let message_id = parsed.headers.get_first_value("Message-ID").unwrap_or_default();
            Ok((subject, from, date, message_id))
        }
        Err(e) => {
            warn!("Failed to parse header with mailparse: {}, using fallback", e);
            // Fallback to simple parsing
            let header_str = String::from_utf8_lossy(header);
            let mut subject = String::new();
            let mut from = String::new();
            let mut date = String::new();
            let mut message_id = String::new();
            
            for line in header_str.lines() {
                if let Some(value) = line.strip_prefix("Subject:") {
                    subject = value.trim().to_string();
                } else if let Some(value) = line.strip_prefix("From:") {
                    from = value.trim().to_string();
                } else if let Some(value) = line.strip_prefix("Date:") {
                    date = value.trim().to_string();
                } else if let Some(value) = line.strip_prefix("Message-ID:") {
                    message_id = value.trim().to_string();
                }
            }
            
            Ok((subject, from, date, message_id))
        }
    }
}

// Utility to truncate strings for logging (UTF-8 safe)
fn truncate_string(s: &str, max_len: usize) -> String {
    if s.len() <= max_len {
        s.to_string()
    } else {
        // Find the nearest valid UTF-8 boundary
        let mut end = max_len;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}...", &s[..end])
    }
}