---
default: major
---

# A stream ends when its consumer has it

`Producer::close` succeeds only when the consumer has each byte and the end of the stream. When the consumer leaves or the connection ends before that, it returns `StreamError::ConsumerGone`. The wait has no limit of its own: it takes as long as the consumer needs, and with a silent consumer as long as the idle timeout of the connection. The same holds for `Producer::close_or_abandon` with a consumer, for `habilis_network_stream_close`, for the `close` of the browser producer, and for the `habilis-network-stream` binary, which reports the error and exits with 1.
