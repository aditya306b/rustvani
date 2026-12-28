//! Ask the running `plivo_voice_server` to place an outbound call, then wait for its outcome.
//!
//!   plivo_call --to +9198xxxxxxxx --goal "Tell Rahul the meeting moved to 5 pm" [--info "..."]
//!              [--persona outbound] [--confirm] [--no-wait] [--server http://127.0.0.1:7390]
//!              [--env-file ../voice-agent/.env]
//!
//! CONTROL_TOKEN comes from the environment or from the env file (default: the voice-agent .env the
//! systemd service reads). It is sent as X-Control-Token and never printed. `--confirm` is needed for
//! a number that is not in the server's OUTBOUND_ALLOWLIST.

use std::time::Duration;

use serde_json::{json, Value};

const USAGE: &str = "usage: plivo_call --to +9198xxxxxxxx --goal \"...\" [--info \"...\"] [--persona outbound] [--confirm] [--no-wait] [--server URL] [--env-file PATH]";

fn die(msg: impl AsRef<str>) -> ! {
    eprintln!("{}", msg.as_ref());
    std::process::exit(2);
}

#[tokio::main]
async fn main() {
    let mut to = String::new();
    let mut goal = String::new();
    let mut info = String::new();
    let mut persona: Option<String> = None;
    let mut confirm = false;
    let mut wait = true;
    let mut server = std::env::var("VOICE_SERVER").unwrap_or_else(|_| "http://127.0.0.1:7390".into());
    let mut env_file = std::env::var("VOICE_ENV_FILE").unwrap_or_else(|_| concat!(env!("CARGO_MANIFEST_DIR"), "/../voice-agent/.env").into());
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut val = || args.next().unwrap_or_else(|| die(format!("{a} needs a value\n{USAGE}")));
        match a.as_str() {
            "--to" => to = val(),
            "--goal" => goal = val(),
            "--info" => info = val(),
            "--persona" => persona = Some(val()),
            "--server" => server = val(),
            "--env-file" => env_file = val(),
            "--confirm" => confirm = true,
            "--no-wait" => wait = false,
            "-h" | "--help" => {
                println!("{USAGE}");
                return;
            }
            other => die(format!("unknown argument {other}\n{USAGE}")),
        }
    }
    if to.is_empty() || goal.is_empty() {
        die(USAGE);
    }
    let token = std::env::var("CONTROL_TOKEN").ok().filter(|t| !t.is_empty()).or_else(|| {
        dotenvy::from_path_iter(&env_file)
            .ok()?
            .filter_map(|kv| kv.ok())
            .find(|(k, _)| k == "CONTROL_TOKEN")
            .map(|(_, v)| v)
            .filter(|v| !v.is_empty())
    });
    let Some(token) = token else { die(format!("CONTROL_TOKEN not found in the environment or in {env_file}")) };

    let server = server.trim_end_matches('/').to_string();
    let c = reqwest::Client::new();
    let mut body = json!({ "to": to, "goal": goal, "info": info, "confirm": confirm });
    if let Some(p) = persona {
        body["persona"] = json!(p);
    }
    let r = match c.post(format!("{server}/call")).header("x-control-token", &token).json(&body).timeout(Duration::from_secs(90)).send().await {
        Ok(r) => r,
        Err(e) => die(format!("server not reachable at {server}: {}", e.without_url())),
    };
    let status = r.status();
    let v: Value = r.json().await.unwrap_or(Value::Null);
    if !status.is_success() {
        die(format!("refused ({}): {}", status.as_u16(), v.get("error").and_then(|e| e.as_str()).map(String::from).unwrap_or_else(|| v.to_string())));
    }
    let sid = v["session"].as_str().unwrap_or("").to_string();
    println!("session {sid}\nopening: {}", v["opening"].as_str().unwrap_or(""));
    if !wait {
        return;
    }
    println!("calling... (Ctrl+C stops waiting, not the call)");
    // Ring timeout + max call length + summary: give up waiting after 15 minutes.
    let until = std::time::Instant::now() + Duration::from_secs(900);
    while std::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_secs(3)).await;
        let Ok(r) = c.get(format!("{server}/calls/{sid}")).header("x-control-token", &token).timeout(Duration::from_secs(10)).send().await else { continue };
        let st: Value = r.json().await.unwrap_or(Value::Null);
        if st["status"] == "done" {
            let o = &st["outcome"];
            println!("done ({}, {} s): {}", st["end_reason"].as_str().unwrap_or("?"), st["duration_s"], o["summary"].as_str().unwrap_or(""));
            if let Some(m) = o["message_for_owner"].as_str().filter(|m| !m.is_empty()) {
                println!("message: {m}");
            }
            if !o["goal_achieved"].is_null() {
                println!("goal achieved: {}", o["goal_achieved"]);
            }
            println!("record: {}", st["file"].as_str().unwrap_or(""));
            return;
        }
    }
    println!("still not done after 15 minutes (no answer, or the server lost the session); check calls/ and calls/plivo-events.log");
}
