use std::{fs::File, io::Read, sync::mpsc::channel};

use anyhow::Result;
use rumqttc::{Client, MqttOptions};
use serde::{Deserialize, Serialize};

mod radio;
mod util;

mod prelude {
    pub use crate::util::*;
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Config {
    sample_rate: f32,

    mqtt_id: String,
    mqtt_host: String,
    mqtt_port: u16,
}

fn load_config(path: &str) -> Result<Config> {
    let mut data = vec![];
    File::open(path)?.read_to_end(&mut data)?;

    let config = serde_json::from_slice(&data)?;
    Ok(config)
}

fn main() -> Result<()> {
    let config_path = std::env::args()
        .skip(1)
        .next()
        .expect("Expected config file name as an argument");

    let config = load_config(&config_path)?;

    let mqtt = MqttOptions::new(config.mqtt_id, config.mqtt_host, config.mqtt_port);

    let (mqtt, mut eventloop) = Client::new(mqtt, 10);

    let (sender, radio_events) = channel();
    std::thread::spawn(move || radio::run(config.sample_rate, sender));

    std::thread::spawn(move || {
        for event in radio_events.iter() {
            let topic = format!("mfro/honeywell5816/{}", event.device_id);
            let payload = serde_json::to_vec(&event.state).unwrap();

            mqtt.publish(topic, rumqttc::QoS::AtLeastOnce, true, payload)
                .expect("failed to publish to mosquitto");
        }
    });

    for event in eventloop.iter() {
        event?;
    }

    Ok(())
}
