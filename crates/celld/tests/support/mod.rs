// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `celld dev` on a generated Worker, for tests that talk to it over HTTP.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub struct Dev {
    child: Child,
    client: reqwest::Client,
    pub url: String,
    pub project: tempfile::TempDir,
}

impl Drop for Dev {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Dev {
    pub async fn start(config: &str, worker: &str, env: &[(&str, &str)]) -> Self {
        let project = tempfile::tempdir().unwrap();
        std::fs::write(project.path().join("wrangler.json"), config).unwrap();
        std::fs::write(project.path().join("index.js"), worker).unwrap();
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let log = std::fs::File::create(project.path().join("dev.log")).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CELLD_") {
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
        let mut dev = Self {
            child,
            // Longer than the 30-second block limit, so that a deadlock shows
            // its rejections.
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(40))
                .build()
                .unwrap(),
            url: format!("http://127.0.0.1:{port}"),
            project,
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        let health = format!("{}/.well-known/celld/health", dev.url);
        while !dev
            .client
            .get(&health)
            .send()
            .await
            .is_ok_and(|response| response.status().is_success())
        {
            let exited = dev.child.try_wait().unwrap();
            assert!(
                exited.is_none() && Instant::now() < deadline,
                "celld dev did not start: {exited:?}\n{}",
                dev.log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        dev
    }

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
        let mut tree = vec![self.child.id() as usize];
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
