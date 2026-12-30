"""按群聊保存飞书图片原件，供监听进程和 Web 控制台共用。"""
import os
import tempfile
from pathlib import Path
from typing import Optional
from urllib.parse import quote

from . import accounts
from .auth import LarkAuth
from .media import IMAGE_FORMATS, download_message_resource, image_format


def _chat_directory(account_id: str, chat_id: str) -> Path:
    return accounts.home_of(account_id) / 'images' / ('chat-' + quote(str(chat_id), safe=''))


def enabled(account_id: str, chat_id: str) -> bool:
    return (_chat_directory(account_id, chat_id) / '.archive-enabled').is_file()


def set_enabled(account_id: str, chat_id: str, value: bool) -> None:
    directory = _chat_directory(account_id, chat_id)
    marker = directory / '.archive-enabled'
    if value:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        marker.touch(mode=0o600)
    else:
        marker.unlink(missing_ok=True)


def find_image(account_id: str, chat_id: str, msg_id: str) -> Optional[tuple[Path, str]]:
    directory = _chat_directory(account_id, chat_id)
    name = 'message-' + quote(str(msg_id), safe='')
    for ext, content_type in IMAGE_FORMATS.values():
        path = directory / (name + ext)
        if path.is_file():
            return path, content_type
    return None


def save_image(account_id: str, auth: LarkAuth, msg: dict) -> tuple[Path, str]:
    """流式下载原始字节，校验格式后再原子发布供控制台读取。"""
    chat_id, msg_id = msg['chat_id'], msg['msg_id']
    existing = find_image(account_id, chat_id, msg_id)
    if existing is not None:
        return existing

    directory = _chat_directory(account_id, chat_id)
    with tempfile.NamedTemporaryFile(dir=directory, prefix='.download-', delete=False) as temp_file:
        temp_path = Path(temp_file.name)
    try:
        download_message_resource(auth, msg, out_path=str(temp_path))
        ext, content_type = image_format(temp_path)
        path = directory / ('message-' + quote(str(msg_id), safe='') + ext)
        os.replace(temp_path, path)
        return path, content_type
    finally:
        temp_path.unlink(missing_ok=True)
