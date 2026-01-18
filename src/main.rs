use anyhow::Result;
use std::env;
use reqwest;
use std::time::Duration;
use tokio::fs::File;
use tokio::{io::AsyncWriteExt, sync::mpsc,  time::sleep,};
use console::Term;

enum Command {
    Stop,
    Pause,
}

async fn downloader(url: &String, ft: &String, mut rx: mpsc::Receiver<Command>) {
    let mut res = reqwest::get(url).await.unwrap();
    let path = format!("output.{}", ft);
    let mut file = File::create(path).await.unwrap();
    let mut paused = false;

    loop {
        if paused {
            if let Some(inst) = rx.recv().await {
                match inst {
                    Command::Stop => {
                        println!("stopped");
                        break;
                    }
                    Command::Pause => {
                        if paused {
                            paused = !paused;
                            println!("downloading...");
                        } else {
                            paused = !paused;
                            println!("resumed");
                        }
                    }
                }
            }
        } else {
            tokio::select! {
                result = res.chunk() => {
                    if let Ok(Some(chunk)) = result {
                        file.write_all(&chunk).await.unwrap();
                        sleep(Duration::from_secs(1)).await;

                        println!("Wrote {} bytes", chunk.len());
                    } else {
                        break;
                    }
                }
                inst = rx.recv() => {
                    match inst {
                        Some(Command::Stop) => {
                            println!("stopped");
                            break;
                        }
                        Some(Command::Pause) => {
                            if paused {
                                paused = !paused;
                                println!("downloading...");
                            } else {
                                paused = !paused;
                                println!("paused");
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args().collect();
    let url = &args[1];
    let ft = &args[2];
    let (tx, rx) = mpsc::channel(1);

    tokio::spawn(async move {
        loop {
            let term = Term::buffered_stdout();
            if let Ok(character) = term.read_char() {
                match character {
                    'p' => {
                        tx.send(Command::Pause).await.unwrap();
                    },
                    'c' => { tx.send(Command::Stop).await.unwrap();
                        break;
                    },
                    _ => println!("enter p for pause and c for cancel")
                }
            }
        }
    });
    downloader(url, ft, rx).await;
    Ok(())
}

