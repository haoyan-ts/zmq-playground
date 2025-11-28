import sys
import time
from pub_sub import Sub
from loguru import logger


def main():
    """Run the subscriber script."""
    logger.info("Starting subscriber script")

    # Get topics from command line arguments, or use default
    if len(sys.argv) > 1:
        topics = sys.argv[1:]
        logger.info(f"Subscribing to topics from command line: {topics}")
    else:
        # Default: subscribe to all topics
        topics = [""]
        logger.info("No topics specified, subscribing to all topics")

    # Initialize subscriber
    sub = Sub()

    # Subscribe to specified topics
    for topic in topics:
        sub.subscribe(topic)

    try:
        logger.info(
            "Subscriber ready, checking for messages every 1 second (half frequency)..."
        )
        while True:
            # Get only the latest message, discarding any accumulated older messages
            # Logging will show how many messages were discarded
            message = sub.receive_latest()

            if message:
                print(f"\n{'=' * 60}")
                print(f"Topic: {message.get('topic', 'unknown')}")
                print(f"Timestamp: {message.get('timestamp', 'unknown')}")
                print(f"Data: {message.get('data', {})}")
                print(f"{'=' * 60}\n")

            # Wait 1 second before next check (half of publisher's 0.5 second frequency)
            time.sleep(1)

    except KeyboardInterrupt:
        logger.info("Subscriber interrupted by user")
    except Exception as e:
        logger.error(f"Subscriber error: {e}")
    finally:
        sub.close()
        logger.info("Subscriber script ended")


if __name__ == "__main__":
    main()
