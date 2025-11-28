import zmq
import msgpack
import msgpack_numpy
from loguru import logger
from typing import Optional
from datetime import datetime

# Enable numpy array support in msgpack
msgpack_numpy.patch()


class Pub:
    """Publisher class for ZMQ PUB/SUB pattern with topic filtering and msgpack serialization."""

    def __init__(self, address: str = "tcp://*:5555"):
        """
        Initialize the publisher.

        Args:
            address: Address to bind the PUB socket to (default: tcp://*:5555)
        """
        self.context = zmq.Context()
        self.socket = self.context.socket(zmq.PUB)
        self.address = address
        self.socket.bind(address)
        logger.info(f"Publisher bound to {address}")

    def publish(self, topic: str, data: dict) -> None:
        """
        Publish a message with a topic.

        Args:
            topic: Topic name for the message
            data: Dictionary data to send (will be serialized with msgpack)
        """
        message = {
            "topic": topic,
            "data": data,
            "timestamp": datetime.now().isoformat(),
        }

        try:
            # Encode message with msgpack (numpy arrays supported via msgpack-numpy)
            encoded_payload = msgpack.packb(message)
            if encoded_payload is not None:
                logger.debug(
                    f"Encoded message for topic '{topic}': {len(encoded_payload)} bytes"
                )
                # Send topic as first frame, payload as second frame
                self.socket.send_multipart([topic.encode("utf-8"), encoded_payload])
            else:
                raise ValueError("Failed to encode message with msgpack")
            logger.info(f"Published message to topic '{topic}'")
        except Exception as e:
            logger.error(f"Error publishing message to topic '{topic}': {e}")
            raise

    def close(self) -> None:
        """Close the socket and context."""
        self.socket.close()
        self.context.term()
        logger.info("Publisher closed")


class Sub:
    """Subscriber class for ZMQ PUB/SUB pattern with topic filtering and msgpack deserialization."""

    def __init__(self, address: str = "tcp://localhost:5555"):
        """
        Initialize the subscriber.

        Args:
            address: Address to connect the SUB socket to (default: tcp://localhost:5555)
        """
        self.context = zmq.Context()
        self.socket = self.context.socket(zmq.SUB)
        self.address = address
        # Set high-water mark to 1 to prevent message accumulation
        # This ensures only the latest message is kept in the queue
        self.socket.setsockopt(zmq.RCVHWM, 1)
        self.socket.connect(address)
        logger.info(f"Subscriber connected to {address}")

    def subscribe(self, topic: str) -> None:
        """
        Subscribe to a specific topic.

        Args:
            topic: Topic name to subscribe to (use empty string for all topics)
        """
        self.socket.setsockopt_string(zmq.SUBSCRIBE, topic)
        logger.info(f"Subscribed to topic: '{topic}'")

    def receive(self, timeout: Optional[int] = None) -> Optional[dict]:
        """
        Receive a message.

        Args:
            timeout: Timeout in milliseconds (None for blocking)

        Returns:
            Dictionary with decoded message or None if timeout
        """
        try:
            if timeout is not None:
                self.socket.setsockopt(zmq.RCVTIMEO, timeout)

            # Receive multipart message: [topic, payload]
            parts = self.socket.recv_multipart()

            if len(parts) != 2:
                logger.warning(
                    f"Received unexpected message format: {len(parts)} parts"
                )
                return None

            topic = parts[0].decode("utf-8")
            encoded_payload = parts[1]

            logger.debug(
                f"Received message from topic '{topic}': {len(encoded_payload)} bytes"
            )

            # Decode msgpack payload (numpy arrays supported via msgpack-numpy)
            message = msgpack.unpackb(encoded_payload, raw=False)
            logger.info(f"Received and decoded message from topic '{topic}'")

            return message
        except zmq.Again:
            logger.debug("Receive timeout")
            return None
        except Exception as e:
            logger.error(f"Error receiving message: {e}")
            raise

    def receive_latest(self) -> Optional[dict]:
        """
        Drain all available messages and return only the latest one.
        This prevents message accumulation by discarding older messages.

        Returns:
            Dictionary with the latest decoded message or None if no messages available
        """
        latest_message = None
        messages_received = 0

        # Set socket to non-blocking mode temporarily
        old_timeout = self.socket.getsockopt(zmq.RCVTIMEO)
        self.socket.setsockopt(zmq.RCVTIMEO, 0)

        try:
            # Drain all available messages, keeping only the latest
            while True:
                try:
                    parts = self.socket.recv_multipart()
                    if len(parts) == 2:
                        encoded_payload = parts[1]
                        if encoded_payload is not None:
                            message = msgpack.unpackb(encoded_payload, raw=False)
                            latest_message = message
                            messages_received += 1
                except zmq.Again:
                    # No more messages available
                    break
        finally:
            # Restore original timeout setting
            self.socket.setsockopt(zmq.RCVTIMEO, old_timeout)

        if latest_message:
            if messages_received > 1:
                discarded_count = messages_received - 1
                logger.info(
                    f"Received {messages_received} messages, discarded {discarded_count} older message(s), "
                    f"processing latest from topic '{latest_message.get('topic', 'unknown')}'"
                )
            else:
                logger.info(
                    f"Received message from topic '{latest_message.get('topic', 'unknown')}'"
                )
        elif messages_received == 0:
            logger.debug("No messages available")

        return latest_message

    def close(self) -> None:
        """Close the socket and context."""
        self.socket.close()
        self.context.term()
        logger.info("Subscriber closed")
