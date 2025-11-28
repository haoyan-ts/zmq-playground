# ZMQ PUB/SUB Testing Project

This project demonstrates the ZeroMQ PUB/SUB pattern with topic filtering and msgpack serialization.

## Features

- PUB/SUB pattern implementation
- Topic filtering (subscribe to specific topics)
- msgpack serialization/deserialization with numpy array support
- Automated message sending/receiving
- Comprehensive debug logging with loguru

## Installation

Install the required dependencies:

```bash
pip install -r requirements.txt
```

## Usage

### Running the Publisher

Start the publisher script to send messages automatically:

```bash
python pub_script.py
```

The publisher will:
- Bind to `tcp://*:5555`
- Send messages every 2 seconds
- Rotate through topics: "news", "weather", "sports"
- Use structured message format with topic, data, and timestamp
- Include numpy arrays in message payloads (serialized with msgpack-numpy)

### Running the Subscriber

Start the subscriber script to receive messages:

```bash
# Subscribe to all topics
python sub_script.py

# Subscribe to specific topics
python sub_script.py news weather

# Subscribe to a single topic
python sub_script.py sports
```

The subscriber will:
- Connect to `tcp://localhost:5555`
- Subscribe to specified topics (or all if none specified)
- Continuously receive and display messages
- Decode msgpack payloads automatically

## Message Format

Messages are structured dictionaries with the following format:

```python
{
    "topic": "news",
    "data": {
        "message": "Breaking: New technology breakthrough announced",
        "sequence": 0,
        "sensor_data": numpy.array([...], dtype=numpy.float32),
        "temperature_readings": numpy.array([...], dtype=numpy.float64)
    },
    "timestamp": "2024-01-01T12:00:00.123456"
}
```

Note: numpy arrays are automatically serialized/deserialized using msgpack-numpy.

## Topics

The publisher sends messages on three hardcoded topics:
- `news` - News updates
- `weather` - Weather information
- `sports` - Sports updates

## Logging

All operations are logged using loguru for debugging:
- Socket binding/connection
- Topic subscription
- Message encoding/decoding (including numpy arrays)
- Message publishing/reception
- Errors and exceptions

