import time
import numpy as np
from pub_sub import Pub
from loguru import logger


def main():
    """Run the publisher script."""
    logger.info("Starting publisher script")

    # Initialize publisher
    pub = Pub()

    # Topics to rotate through
    # topics = ["news", "weather", "sports"]
    topics = ["weather"]
    topic_data = {
        "news": [
            "Breaking: New technology breakthrough announced",
            "Local elections conclude successfully",
            "International summit reaches agreement",
        ],
        "weather": [
            "Sunny skies expected today, 25°C",
            "Rain forecast for tomorrow afternoon",
            "Clear conditions with light breeze",
        ],
        "sports": [
            "Championship game scheduled for next week",
            "New record set in track and field",
            "Team wins regional tournament",
        ],
    }

    topic_index = 0
    message_index = 0

    try:
        logger.info("Publisher ready, sending messages every 0.5 seconds")
        while True:
            # Get current topic
            topic = topics[topic_index]

            # Get message data for this topic
            # Include numpy array as sample data
            data = {
                "message": topic_data[topic][message_index % len(topic_data[topic])],
                "sequence": message_index,
                "sensor_data": np.random.rand(10).astype(np.float32),
                "temperature_readings": np.array(
                    [20.5, 21.2, 22.1, 19.8, 20.9], dtype=np.float64
                ),
            }

            # Publish message
            pub.publish(topic, data)

            # Rotate to next topic
            topic_index = (topic_index + 1) % len(topics)
            message_index += 1

            # Wait 0.05 seconds before next message (higher frequency)
            time.sleep(0.05)

    except KeyboardInterrupt:
        logger.info("Publisher interrupted by user")
    except Exception as e:
        logger.error(f"Publisher error: {e}")
    finally:
        pub.close()
        logger.info("Publisher script ended")


if __name__ == "__main__":
    main()
