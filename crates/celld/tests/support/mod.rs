// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `celld dev` on a generated Worker, for tests that talk to it over HTTP.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// A process that ends with its owner.
struct Stopped(Child);

impl Drop for Stopped {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub struct Dev {
    _child: Stopped,
    client: reqwest::Client,
    pub url: String,
    /// For a test with a client of its own.
    #[allow(dead_code)]
    pub port: u16,
    #[allow(dead_code)]
    pub project: tempfile::TempDir,
}

impl Dev {
    pub async fn start(config: &str, worker: &str, env: &[(&str, &str)]) -> Self {
        let project = tempfile::tempdir().unwrap();
        std::fs::write(project.path().join("wrangler.json"), config).unwrap();
        std::fs::write(project.path().join("index.js"), worker).unwrap();
        Self::start_in(project, env).await
    }

    /// Start on the files of `project`.
    pub async fn start_in(project: tempfile::TempDir, env: &[(&str, &str)]) -> Self {
        // `celld dev` takes no port 0. Another process can take the port that was free
        // here before the node binds it, and then the next port is as good.
        let mut project = project;
        for _ in 0..10 {
            match Self::start_on_a_port(project, env).await {
                Ok(dev) => return dev,
                Err(lost) => project = lost,
            }
        }
        panic!("ten ports in a row were taken");
    }

    /// Kill the node in the middle of its work, and start one on the same files.
    #[allow(dead_code)]
    pub async fn kill_and_start_again(self, env: &[(&str, &str)]) -> Self {
        let Self {
            _child, project, ..
        } = self;
        // The node first: without its supervisor it would stop in good order.
        let node = Command::new("pkill")
            .args(["-KILL", "-P", &_child.0.id().to_string()])
            .status();
        assert!(node.unwrap().success());
        drop(_child);
        Self::start_in(project, env).await
    }

    /// The project again when another process has the port.
    async fn start_on_a_port(
        project: tempfile::TempDir,
        env: &[(&str, &str)],
    ) -> Result<Self, tempfile::TempDir> {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let log = std::fs::File::create(project.path().join("dev.log")).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
        for (name, _) in std::env::vars_os() {
            // The place of esbuild is about the machine and not about the node.
            if name.to_string_lossy().starts_with("CELLD_") && name != "CELLD_ESBUILD" {
                command.env_remove(name);
            }
        }
        let child = command
            .args(["dev", "--no-watch", "--logs", "--port", &port.to_string()])
            .current_dir(project.path())
            .envs(env.iter().copied())
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        let mut child = Stopped(child);
        // Longer than the 30-second block limit, so that a deadlock shows its
        // rejections.
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(40))
            .build()
            .unwrap();
        let url = format!("http://127.0.0.1:{port}");
        let written = || std::fs::read_to_string(project.path().join("dev.log")).unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        let health = format!("{url}/.well-known/celld/health");
        // Whoever has taken the port can answer there too, so the node itself has to say
        // that it listens.
        let listens = format!("celld listening on 127.0.0.1:{port} ");
        while !written().contains(&listens)
            || !(client.get(&health).send().await)
                .is_ok_and(|response| response.status().is_success())
        {
            let exited = child.0.try_wait().unwrap();
            if exited.is_some() && written().contains("Address already in use") {
                return Err(project);
            }
            assert!(
                exited.is_none() && Instant::now() < deadline,
                "celld dev did not start: {exited:?}\n{}",
                written()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(Self {
            _child: child,
            client,
            url,
            port,
            project,
        })
    }

    /// Stop the node as Ctrl-C does, and keep the project with its state.
    #[allow(dead_code)]
    pub fn stop(self) -> tempfile::TempDir {
        let Self {
            _child: mut child,
            project,
            ..
        } = self;
        let pid = child.0.id().to_string();
        let kill = Command::new("kill").args(["-INT", &pid]).status();
        assert!(kill.unwrap().success());
        child.0.wait().unwrap();
        project
    }

    #[allow(dead_code)]
    pub fn log(&self) -> String {
        std::fs::read_to_string(self.project.path().join("dev.log")).unwrap_or_default()
    }

    /// The memory in MiB of `celld dev` and of the node that it runs.
    #[allow(dead_code)]
    pub fn memory(&self) -> usize {
        let ps = Command::new("ps")
            .args(["-axo", "pid=,ppid=,rss="])
            .output()
            .unwrap();
        let all: Vec<Vec<usize>> = String::from_utf8_lossy(&ps.stdout)
            .lines()
            .map(|line| line.split_whitespace().flat_map(str::parse).collect())
            .collect();
        let mut tree = vec![self._child.0.id() as usize];
        let mut kib = 0;
        while let Some(pid) = tree.pop() {
            for process in &all {
                if process[0] == pid {
                    kib += process[2];
                } else if process[1] == pid {
                    tree.push(process[0]);
                }
            }
        }
        kib / 1024
    }

    /// The status and the body, or status 0 and the error of the request.
    #[allow(dead_code)] // Not every test that takes this module asks for it.
    pub async fn get(&self, path: &str) -> (u16, String) {
        let response = match self.client.get(format!("{}{path}", self.url)).send().await {
            Ok(response) => response,
            Err(error) => return (0, format!("{error:?}")),
        };
        (
            response.status().as_u16(),
            response.text().await.unwrap_or_default(),
        )
    }
}
