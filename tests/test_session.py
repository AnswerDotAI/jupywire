"Wire interoperability, websocket framing, and real connection-file stories."
import json, stat, struct, tempfile
from pathlib import Path
from datetime import datetime, timezone, date

import pytest
from jupyter_client import BlockingKernelClient
from jupyter_client.session import Session as JCSession

from jupywire.session import Session, to_frame, from_frame, DELIM
from jupywire.connect import write_connection_file


def test_authenticated_exchange_story():
    "Exchange signed messages both ways with jupyter_client, including rich content and binary buffers."
    ours, peer = Session(key=b'secret'), JCSession(key=b'secret')
    content = dict(data={'image/png': b'xy'}, when=date(2026, 1, 2), tags={'a'}, at=datetime(2026, 1, 2, tzinfo=timezone.utc))
    request = ours.msg('display_data', content, metadata=dict(cell='one'))
    request['buffers'] = [memoryview(b'raw buffer')]
    frames = ours.serialize(request, ident=[b'router', b'kernel'])
    assert frames[2] == DELIM and ours.sign(frames[4:8]) == peer.sign(frames[4:8])
    ids, body = peer.feed_identities(frames)
    got = peer.deserialize(body)
    assert ids == [b'router', b'kernel'] and got['metadata'] == dict(cell='one')
    assert got['content'] == dict(data={'image/png': 'eHk='}, when='2026-01-02', tags=['a'], at='2026-01-02T00:00:00Z')
    assert bytes(got['buffers'][0]) == b'raw buffer'
    reply = peer.msg('display_reply', content, parent=got)
    frames = list(map(memoryview, peer.serialize(reply, ident=b'kernel') + [b'return buffer']))
    ids, received = ours.deserialize(frames)
    assert ids == [b'kernel'] and received['parent_header']['msg_id'] == request['msg_id']
    assert received['content'] == got['content'] and bytes(received['buffers'][0]) == b'return buffer'
    with pytest.raises(ValueError, match='Duplicate Signature'): ours.deserialize(frames)
    fresh = peer.serialize(peer.msg('another_reply', dict(x=1)))
    with pytest.raises(ValueError, match='Invalid Signature'): ours.deserialize([*fresh[:-1], b'{"x":2}'])
    with pytest.raises(ValueError, match='Unsigned Message'): ours.deserialize([DELIM,b'', *fresh[2:]])
    assert ours.deserialize(fresh, content=False)[1]['content'] == fresh[-1]
    assert ours.deserialize(fresh)[1]['content'] == dict(x=1)
    assert Session().sign(fresh[2:]) != Session().sign(fresh[2:])
    unsigned = Session(key=b'')
    _, body = peer.feed_identities(unsigned.serialize(unsigned.msg('status', dict(execution_state='idle'))))
    assert body[0] == b'' and JCSession(key=b'').deserialize(body)['content']['execution_state'] == 'idle'


def test_websocket_framing_story():
    "A text frame revives header dates; a message with buffers becomes a binary frame that keeps the body and each opaque buffer separate."
    session = Session()
    msg = session.msg('display_data', dict(data={'text/plain': 'hi'}), parent=session.msg('execute_request'))
    text = to_frame(msg)
    assert isinstance(text, str) and from_frame(text) == dict(msg, buffers=[])
    msg['buffers'] = [b'first', b'\0\xffsecond']
    frame = to_frame(msg)
    count, start, first, second = struct.unpack('!4I', frame[:16])
    assert (count, start) == (3, 16)
    assert json.loads(frame[start:first])['content'] == msg['content']
    assert [frame[first:second], frame[second:]] == msg['buffers']
    received = from_frame(frame)
    assert received['header'] == msg['header'] and received['parent_header'] == msg['parent_header']
    assert received['content'] == msg['content'] and [bytes(b) for b in received['buffers']] == msg['buffers']


def test_connection_file_story(tmp_path, monkeypatch):
    "The persisted credentials and allocated ports load directly into a real jupyter_client."
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path))  # Keep directory permission changes local.
    fname, cfg = write_connection_file(key=b'secret')
    path = Path(fname)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600 and json.loads(path.read_text()) == cfg
    client = BlockingKernelClient(connection_file=fname)
    client.load_connection_file()
    names = ('shell_port', 'iopub_port', 'stdin_port', 'control_port', 'hb_port')
    ports = [cfg[name] for name in names]
    assert len(set(ports)) == 5 and all(port > 0 for port in ports)
    assert [getattr(client, name) for name in names] == ports
    assert client.ip == '127.0.0.1' and client.transport == 'tcp' and client.session.key == b'secret'

    path.chmod(0o644)
    saved, ipc = write_connection_file(fname, transport='ipc', ip=str(tmp_path/'sock'), control_port=1)
    assert saved == fname and len({ipc[k] for k in names}) == 5
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
