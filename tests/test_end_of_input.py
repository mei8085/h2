"""
Tests for signalling the end of the inbound data to an H2Connection.
"""
from __future__ import annotations

import pytest

import h2.config
import h2.connection
import h2.events
import h2.exceptions
import h2.frame_buffer

REQUEST_HEADERS = [
    (":authority", "example.com"),
    (":path", "/"),
    (":scheme", "https"),
    (":method", "GET"),
]


def _server_connection():
    config = h2.config.H2Configuration(client_side=False)
    connection = h2.connection.H2Connection(config=config)
    connection.initiate_connection()
    return connection


class TestFrameBufferEndOfInput:
    """
    The FrameBuffer can be told that its input has ended.
    """

    def test_end_input_is_idempotent(self) -> None:
        buffer = h2.frame_buffer.FrameBuffer()
        assert not buffer.input_ended
        buffer.end_input()
        buffer.end_input()
        assert buffer.input_ended

    def test_add_data_after_end_input_is_rejected(self) -> None:
        buffer = h2.frame_buffer.FrameBuffer()
        buffer.end_input()
        with pytest.raises(h2.exceptions.ProtocolError):
            buffer.add_data(b"data")

    def test_complete_input_at_frame_boundary(self, frame_factory) -> None:
        buffer = h2.frame_buffer.FrameBuffer()
        buffer.max_frame_size = 65535
        buffer.add_data(frame_factory.build_settings_frame({}).serialize())
        assert list(buffer)
        buffer.end_input()
        # Nothing pending: the input ended at a frame boundary.
        buffer.check_complete()

    def test_incomplete_frame_header(self, frame_factory) -> None:
        buffer = h2.frame_buffer.FrameBuffer()
        buffer.max_frame_size = 65535
        serialized = frame_factory.build_ping_frame(b"deadbeef").serialize()
        buffer.add_data(serialized[:5])
        buffer.end_input()

        with pytest.raises(h2.exceptions.IncompleteFrameError) as exc_info:
            buffer.check_complete()

        assert exc_info.value.offset == 5
        assert exc_info.value.stream_id is None

    def test_incomplete_frame_body(self, frame_factory) -> None:
        buffer = h2.frame_buffer.FrameBuffer()
        buffer.max_frame_size = 65535
        serialized = frame_factory.build_ping_frame(b"deadbeef").serialize()
        buffer.add_data(serialized[:-2])
        buffer.end_input()

        with pytest.raises(h2.exceptions.IncompleteFrameError) as exc_info:
            buffer.check_complete()

        assert exc_info.value.offset == len(serialized) - 2
        assert exc_info.value.stream_id == 0

    def test_unterminated_header_block(self, frame_factory) -> None:
        buffer = h2.frame_buffer.FrameBuffer()
        buffer.max_frame_size = 65535
        frame = frame_factory.build_headers_frame(REQUEST_HEADERS, stream_id=1)
        frame.flags.discard("END_HEADERS")
        serialized = frame.serialize()
        buffer.add_data(serialized)
        assert list(buffer) == []
        buffer.end_input()

        with pytest.raises(h2.exceptions.IncompleteHeaderBlockError) as exc_info:
            buffer.check_complete()

        assert exc_info.value.offset == len(serialized)
        assert exc_info.value.stream_id == 1


class TestReceiveEndOfInput:
    """
    Tests for H2Connection.receive_end_of_input.
    """

    def test_complete_input_returns_normally(self, frame_factory) -> None:
        connection = _server_connection()
        connection.receive_data(frame_factory.preamble())
        events = connection.receive_data(
            frame_factory.build_headers_frame(REQUEST_HEADERS).serialize(),
        )
        assert len(events) == 1

        assert connection.receive_end_of_input() == []

    def test_repeated_calls_do_not_deliver_events_again(self, frame_factory) -> None:
        connection = _server_connection()
        connection.receive_data(frame_factory.preamble())
        connection.receive_data(
            frame_factory.build_headers_frame(REQUEST_HEADERS).serialize(),
        )

        assert connection.receive_end_of_input() == []
        # A second call neither raises nor repeats the header events.
        assert connection.receive_end_of_input() == []

    def test_unterminated_header_block_reports_offset_and_stream(
        self, frame_factory,
    ) -> None:
        connection = _server_connection()
        preamble = frame_factory.preamble()
        connection.receive_data(preamble)

        frame = frame_factory.build_headers_frame(REQUEST_HEADERS, stream_id=1)
        frame.flags.discard("END_HEADERS")
        serialized = frame.serialize()
        assert connection.receive_data(serialized) == []

        with pytest.raises(h2.exceptions.IncompleteHeaderBlockError) as exc_info:
            connection.receive_end_of_input()

        error = exc_info.value
        assert error.stream_id == 1
        assert error.offset == len(preamble) + len(serialized)
        assert error.position == error.offset

    def test_unterminated_header_block_after_continuation(
        self, frame_factory,
    ) -> None:
        connection = _server_connection()
        preamble = frame_factory.preamble()
        connection.receive_data(preamble)

        frame = frame_factory.build_headers_frame(REQUEST_HEADERS, stream_id=3)
        frame.flags.discard("END_HEADERS")
        serialized = frame.serialize()
        continuation = frame_factory.build_continuation_frame(
            b"", stream_id=3,
        ).serialize()
        connection.receive_data(serialized + continuation)

        with pytest.raises(h2.exceptions.IncompleteHeaderBlockError) as exc_info:
            connection.receive_end_of_input()

        assert exc_info.value.stream_id == 3
        assert exc_info.value.offset == (
            len(preamble) + len(serialized) + len(continuation)
        )

    def test_incomplete_frame_reports_offset_and_stream(self, frame_factory) -> None:
        connection = _server_connection()
        preamble = frame_factory.preamble()
        connection.receive_data(preamble)

        serialized = frame_factory.build_ping_frame(b"deadbeef").serialize()
        # Send the frame header and part of the body.
        connection.receive_data(serialized[:-2])

        with pytest.raises(h2.exceptions.IncompleteFrameError) as exc_info:
            connection.receive_end_of_input()

        error = exc_info.value
        assert error.stream_id == 0
        assert error.offset == len(preamble) + len(serialized) - 2

    def test_incomplete_preamble_is_an_incomplete_frame(self, frame_factory) -> None:
        connection = _server_connection()
        connection.receive_data(frame_factory.preamble()[:10])

        with pytest.raises(h2.exceptions.IncompleteFrameError) as exc_info:
            connection.receive_end_of_input()

        assert exc_info.value.offset == 10
        assert exc_info.value.stream_id is None

    def test_incomplete_continuation_header_uses_header_block_stream(
        self, frame_factory,
    ) -> None:
        connection = _server_connection()
        preamble = frame_factory.preamble()
        connection.receive_data(preamble)

        frame = frame_factory.build_headers_frame(REQUEST_HEADERS, stream_id=5)
        frame.flags.discard("END_HEADERS")
        serialized = frame.serialize()
        # A fragment of the CONTINUATION frame header follows: too short to
        # carry a stream ID, but the open header block identifies the stream.
        connection.receive_data(serialized + b"\x00\x00\x00")

        with pytest.raises(h2.exceptions.IncompleteFrameError) as exc_info:
            connection.receive_end_of_input()

        assert exc_info.value.stream_id == 5
        assert exc_info.value.offset == len(preamble) + len(serialized) + 3

    def test_incomplete_data_frame_after_complete_headers(
        self, frame_factory,
    ) -> None:
        connection = _server_connection()
        preamble = frame_factory.preamble()
        connection.receive_data(preamble)

        headers = frame_factory.build_headers_frame(REQUEST_HEADERS, stream_id=1)
        events = connection.receive_data(headers.serialize())
        assert [type(event) for event in events] == [h2.events.RequestReceived]

        data = frame_factory.build_data_frame(b"some data", stream_id=1).serialize()
        connection.receive_data(data[:-4])

        with pytest.raises(h2.exceptions.IncompleteFrameError) as exc_info:
            connection.receive_end_of_input()

        assert exc_info.value.stream_id == 1
        assert exc_info.value.offset == (
            len(preamble) + len(headers.serialize()) + len(data) - 4
        )

    def test_repeated_calls_report_the_same_error(self, frame_factory) -> None:
        connection = _server_connection()
        connection.receive_data(frame_factory.preamble())
        connection.receive_data(
            frame_factory.build_headers_frame(REQUEST_HEADERS).serialize()[:-1],
        )

        first = None
        for _ in range(2):
            with pytest.raises(h2.exceptions.IncompleteInputError) as exc_info:
                connection.receive_end_of_input()
            if first is None:
                first = exc_info.value
            else:
                assert type(exc_info.value) is type(first)
                assert exc_info.value.offset == first.offset
                assert exc_info.value.stream_id == first.stream_id

    def test_no_data_after_end(self, frame_factory) -> None:
        connection = _server_connection()
        connection.receive_data(frame_factory.preamble())
        connection.receive_data(
            frame_factory.build_headers_frame(REQUEST_HEADERS).serialize(),
        )
        connection.receive_end_of_input()

        # No further inbound content is accumulated or processed.
        assert connection.receive_data(
            frame_factory.build_ping_frame(b"deadbeef").serialize(),
        ) == []
        assert connection.incoming_buffer._data == b""
        assert connection.incoming_buffer.input_ended

    def test_events_keep_their_order(self, frame_factory) -> None:
        connection = _server_connection()
        connection.receive_data(frame_factory.preamble())

        first = frame_factory.build_headers_frame(
            REQUEST_HEADERS, flags=["END_STREAM"], stream_id=1,
        )
        events = connection.receive_data(first.serialize())
        assert [type(event) for event in events] == [
            h2.events.RequestReceived,
            h2.events.StreamEnded,
        ]

        # Ending the input afterwards produces no additional events and does
        # not disturb the events already delivered.
        assert connection.receive_end_of_input() == []

    def test_complete_input_leaving_a_trailing_complete_frame(self, frame_factory) -> None:
        connection = _server_connection()
        connection.receive_data(frame_factory.preamble())
        # A SETTINGS frame followed by nothing: the input is complete.
        events = connection.receive_data(
            frame_factory.build_settings_frame({}).serialize(),
        )
        assert [type(event) for event in events] == [
            h2.events.RemoteSettingsChanged,
        ]
        assert connection.receive_end_of_input() == []

    def test_end_of_input_before_any_data_on_client(self) -> None:
        connection = h2.connection.H2Connection()
        connection.initiate_connection()
        # A client has no preamble to wait for, so an empty input is complete.
        assert connection.receive_end_of_input() == []
        assert connection.receive_end_of_input() == []

    def test_end_of_input_before_preamble_on_server(self) -> None:
        connection = _server_connection()
        # A server has not seen any of the mandatory preamble yet.
        with pytest.raises(h2.exceptions.IncompleteFrameError) as exc_info:
            connection.receive_end_of_input()

        assert exc_info.value.offset == 0
        assert exc_info.value.stream_id is None

    def test_error_is_an_incomplete_input_error(self, frame_factory) -> None:
        connection = _server_connection()
        connection.receive_data(frame_factory.preamble())
        serialized = frame_factory.build_ping_frame(b"deadbeef").serialize()
        connection.receive_data(serialized[:-1])

        assert issubclass(
            h2.exceptions.IncompleteFrameError,
            h2.exceptions.IncompleteInputError,
        )
        assert issubclass(
            h2.exceptions.IncompleteHeaderBlockError,
            h2.exceptions.IncompleteInputError,
        )
        with pytest.raises(h2.exceptions.IncompleteInputError):
            connection.receive_end_of_input()

    @pytest.mark.parametrize(
        "method_name",
        ["end_of_input", "end_inbound_data", "end_input", "receive_eof"],
    )
    def test_aliases_behave_like_receive_end_of_input(self, method_name) -> None:
        # A client connection with no data waits for no preamble, so the empty
        # input is complete.
        connection = h2.connection.H2Connection()
        connection.initiate_connection()
        assert not connection.input_ended
        assert getattr(connection, method_name)() == []
        assert connection.input_ended
