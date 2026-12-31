"""一个账号的常驻监听: WS 收消息 -> 入库 -> (可选)交给本地 coding agent。

`lark listen` 和 web 里的「启动账号」共用这一份。
"""
import asyncio
import sys
import tempfile
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

from loguru import logger
from requests import RequestException

from . import accounts, image_archive, memory, tasks
from .agent import AgentDispatcher, get_backend
from .agent.dispatcher import is_stale
from .auth import AuthExpired, LarkAuth
from .client import LarkClient
from .locks import FileLock
from .media import IMAGE_MESSAGE_TYPE
from .storage import Storage


class ListenerError(Exception):
    pass


class AccountLock(FileLock):
    """同一账号同一时间只允许一个进程监听(lark listen 和 lark web 之间也互斥),
    否则两条连接会把每条消息各回复一遍。"""

    def __init__(self, account_id: str):
        super().__init__(accounts.home_of(account_id) / 'listener.lock')


class UserLock(FileLock):
    """同一个飞书用户在本机只允许监听一处。AccountLock 按数据目录区分,换一个 LARKX_HOME
    (另一份数据目录、演示服务)就拦不住;这把锁放在系统临时目录,按区域 + user_id 区分。"""

    def __init__(self, region: str, user_id: str):
        super().__init__(Path(tempfile.gettempdir()) / 'larkx-locks' / f'{region}-{user_id}.lock')


class Listener:
    # idle -> starting -> connecting -> running <-> reconnecting
    # 终态: stopped(被取消) / login_required(凭证失效) / error
    ACTIVE = ('starting', 'connecting', 'running', 'reconnecting')
    CLOSED_WAIT = 2     # 服务端正常关闭 WS 后多久重连
    ERROR_WAIT = 10     # 异常断开后多久重连
    SELF_ECHO_WAIT = 3  # 和自己的会话: 等 lark send 把自己发的消息落库,再判断回显是不是用户亲手发的

    def __init__(self, account_id: str=None, agent: bool=True, cfg: dict=None):
        self.account_id = accounts.normalize(account_id)
        self.agent = agent
        self.cfg = cfg if cfg is not None else accounts.get_settings(self.account_id)
        self.log = logger.bind(account=self.account_id)
        self.state = 'idle'
        self.error = ''
        self.client = None
        self.dispatcher = None
        self.storage = None
        self.task = None
        self.locks = []
        self._background = None      # 定时任务、每日回顾、补收(跑在 client.loop 上)
        self._catchup_from = None    # 需要补收时,从这个时间点之后有动静的会话开始核对
        self._run_loop = None
        self._scope_changed = None
        self._topic_positions = {}

    @property
    def active(self) -> bool:
        return self.state in self.ACTIVE

    def stats(self) -> dict:
        return self.dispatcher.stats() if self.dispatcher else {'busy': 0, 'queued': 0}

    def _selected_chats(self) -> Optional[frozenset[str]]:
        chat_ids = self.cfg.get('listen_chats')
        return None if chat_ids is None else frozenset(str(chat_id) for chat_id in chat_ids)

    def _listens_to(self, chat_id: str, chat_type: int = 0) -> bool:
        selected = self._selected_chats()
        return selected is None or (str(chat_id) in selected and chat_type != 1)

    def _set(self, state: str, error: str=''):
        self.state, self.error = state, error

    def apply_settings(self, new: dict) -> None:
        """运行中热更新设置。dispatcher / backend / on_message 共用同一个 cfg 字典,
        只做 update(不 clear),别的线程读到的永远是完整配置;换后端则替换 dispatcher.backend。"""
        old_backend = self.cfg.get('agent_backend')
        old_chats = self._selected_chats()
        self.cfg.update(new)
        selected = self._selected_chats()
        if self.client and selected != old_chats:
            self.client.account_push_enabled = selected is None
            self._catchup_from = time.time()
            self._run_loop.call_soon_threadsafe(self._scope_changed.set)
        if self.dispatcher and new.get('agent_backend') != old_backend:
            self.dispatcher.backend = get_backend(storage=self.storage, cfg=self.cfg, account_id=self.account_id)
        self.log.info('设置已热更新' + (f',agent 后端 {old_backend} -> {new.get("agent_backend")}' if new.get('agent_backend') != old_backend else ''))

    async def run(self, auth: LarkAuth=None):
        """一直跑,直到被取消(stopped)或凭证失效(抛 AuthExpired)。"""
        self._set('starting')
        try:
            await self._run(auth)
        except asyncio.CancelledError:
            self._set('stopped')
            raise
        except AuthExpired as e:
            # 网络抖动导致校验失败不等于凭证失效,别让用户白白重新扫码
            transient = bool(auth and auth.transient_error)
            self._set('error' if transient else 'login_required', str(e))
            self.log.error(str(e))
            raise
        except Exception as e:
            self._set('error', str(e))
            self.log.error(f'监听异常退出: {e}')
            raise
        finally:
            await self._cleanup()

    async def _cleanup(self):
        if self._background and not self._background.done():
            self._background.cancel()
        if self.dispatcher and self.client and self.client._loop_started:
            try:
                fut = asyncio.run_coroutine_threadsafe(self.dispatcher.shutdown(), self.client.loop)
                await asyncio.wait_for(asyncio.wrap_future(fut), timeout=5)
            except Exception as e:
                self.log.debug(f'关闭 agent 队列失败: {e}')
        if self.client:
            self.client.close()
        if self.storage:
            self.storage.close()
        for lock in self.locks:
            lock.release()
        self.locks = []

    def review_now(self) -> str:
        """网页上点「立即回顾」(在线程里调,会等后台给出结果)。返回 'started' / 'busy' / 'empty';
        账号没在运行或没接 agent 时返回 ''。"""
        if not (self.active and self.dispatcher and self.client and self.client._loop_started):
            return ''
        return asyncio.run_coroutine_threadsafe(self._run_review(), self.client.loop).result(timeout=30)

    async def _run(self, auth: LarkAuth=None):
        self._run_loop = asyncio.get_running_loop()
        self._scope_changed = asyncio.Event()
        lock = AccountLock(self.account_id)
        if not lock.acquire():
            raise ListenerError('该账号已在其他进程中运行（lark listen 或 lark web），同时运行会重复回复。请先停止另一处。')
        self.locks.append(lock)
        if auth is None:
            auth = LarkAuth(self.account_id)
        self.client = client = await asyncio.to_thread(LarkClient, auth)
        client.account_push_enabled = self._selected_chats() is None
        self.storage = st = Storage(account_id=self.account_id)
        if self.agent and (not auth.user_id):
            await asyncio.to_thread(auth._fetch_profile)
            auth.save()
        if self.agent and (not auth.user_id):
            raise ListenerError('无法确定当前账号 user_id,--agent 存在自回环风险,已拒绝启动。请先 lark auth check 确认凭证有效。')
        if auth.user_id:
            region = getattr(getattr(auth, 'region', None), 'name', '') or 'feishu'
            user_lock = UserLock(region, str(auth.user_id))
            if not user_lock.acquire():
                raise ListenerError('这个飞书账号已在本机其他地方运行（另一个数据目录或演示服务），同时运行会重复回复。请先停止另一处。')
            self.locks.append(user_lock)
        cfg = self.cfg
        if self.agent:
            backend = get_backend(storage=st, cfg=cfg, account_id=self.account_id)

            async def reply_fn(chat_id, text, root_id=None, quote_id=None):
                msg_id = await asyncio.to_thread(client.send_msg, text, chat_id, root_id, quote_id)
                # 回执也要落库,否则在「和自己的会话」里它的回显会被当成用户发的,又触发一轮 agent
                if msg_id:
                    st.save_sent(msg_id, chat_id, text, auth.user_id, root_id=root_id)
                return msg_id
            self.dispatcher = AgentDispatcher(backend, reply_fn, cfg=cfg, account_id=self.account_id, storage=st)
            self.dispatcher.denied = lambda msg: self._deny(msg, reply_fn)
            self.dispatcher.accepted = self._ack
        log = self.log
        name_cache = {}

        async def on_message(msg, catchup=False):
            """返回这条是不是第一次入库。catchup: 补收回来的,发送时间太久的只入库不交给 agent。"""
            chat_id = msg['chat_id']
            chat_type = msg.get('chat_type', 0)
            if not self._listens_to(chat_id, chat_type):
                return False
            is_own = str(msg['from_id']) == str(auth.user_id)
            sender_key = (msg['from_id'], chat_id)
            if sender_key not in name_cache:
                name_cache[sender_key] = await asyncio.to_thread(client.get_user_name, msg['from_id'], chat_id)
            if not self._listens_to(chat_id, chat_type):
                return False
            sender_name = name_cache.get(sender_key) or ''
            if chat_id not in name_cache:
                if chat_type in (2, 3):
                    name_cache[chat_id] = await asyncio.to_thread(client.get_group_name, chat_id)
                    if name_cache[chat_id]:
                        st.update_chat_name(chat_id, name_cache[chat_id], chat_type)
                elif chat_type == 1 and not is_own and sender_name:
                    name_cache[chat_id] = sender_name
                    st.update_chat_name(chat_id, sender_name, chat_type)
            chat_name = name_cache.get(chat_id) or ''
            typed_in_self_chat = False
            if is_own and chat_type == 1 and self.dispatcher and (cfg.get('triggers') or {}).get('self_chat_enabled'):
                if await asyncio.to_thread(client.is_self_chat, chat_id):
                    # agent 的回复(lark send)和网页发的消息都按服务端 id 先落库;等落完,库里没有的才是用户亲手发的。
                    # 这一步挡的是死循环: agent 在这个会话里回复,回显回来不能再交给 agent
                    await asyncio.sleep(self.SELF_ECHO_WAIT)
                    typed_in_self_chat = not st.message_exists(msg['msg_id'], chat_id)
            if not self._listens_to(chat_id, chat_type):
                return False
            saved = st.save_message(msg, sender_name=sender_name, chat_name=chat_name,
                                    direction='out' if is_own else 'in')
            if saved:
                where = chat_name or chat_id
                content = msg['content'] or ''
                shown = content[:80] + ('…' if len(content) > 80 else '')
                line = f"[{where}] {sender_name or msg['from_id']}: {shown}"
                if is_own and sys.stderr.isatty():
                    line = f'\x1b[36m{line}\x1b[0m'
                log.info(line)
                # 补收回来的旧消息只入库: 不标已读(对方会看到已读回执),也不交给 agent
                stale = catchup and is_stale(msg)
                if (cfg.get('mark_read') and not is_own and msg.get('position') and not stale
                        and self._listens_to(chat_id, chat_type)):
                    await asyncio.to_thread(client.mark_read, chat_id, msg['position'], [msg['msg_id']])
                if self.dispatcher and not stale and self._listens_to(chat_id, chat_type):
                    await self.dispatcher.submit(msg, chat_name=chat_name, sender_name=sender_name, my_user_id=auth.user_id, self_chat=typed_in_self_chat)
            if (msg.get('msg_type') == IMAGE_MESSAGE_TYPE and self._listens_to(chat_id, chat_type)
                    and image_archive.enabled(self.account_id, chat_id)):
                try:
                    await asyncio.to_thread(image_archive.save_image, self.account_id, auth, msg)
                except (RequestException, OSError, ValueError) as exc:
                    log.warning(f'保存图片失败，会话 {chat_id}，消息 {msg["msg_id"]}：{type(exc).__name__}')
            return saved

        self._on_message, self._auth = on_message, auth
        # 上次停止前最后一条消息之后的都要补收一遍(最多往前 1 天);库里还没有消息的新账号不补
        selected = self._selected_chats()
        last = st.latest_message_time(selected)
        self._catchup_from = max(last, time.time() - 86400) if last else (time.time() if selected else None)
        client._ensure_loop()
        self._background = asyncio.run_coroutine_threadsafe(self._background_loop(), client.loop)
        down_at = None

        def connected():
            self._set('running')
            if down_at is not None and self._catchup_from is None:
                self._catchup_from = down_at

        while True:
            self._scope_changed.clear()
            if self._selected_chats() is not None:
                self._set('running')
                await self._scope_changed.wait()
                down_at = None
                continue
            self._set('connecting' if self.state != 'reconnecting' else 'reconnecting', self.error)
            reason = ''
            try:
                if not await self._connect_until_scope_changes(client, on_message, connected):
                    continue
                reason, wait = 'WS 被服务端关闭', self.CLOSED_WAIT
            except AuthExpired:
                raise
            except Exception as e:
                reason, wait = f'WS 断开: {e}', self.ERROR_WAIT
            down_at = down_at if self.state == 'reconnecting' else time.time()
            self._set('reconnecting', reason)
            log.warning(f'{reason},{wait}s 后重连')
            try:
                await asyncio.wait_for(self._scope_changed.wait(), timeout=wait)
            except asyncio.TimeoutError:
                pass

    async def _connect_until_scope_changes(self, client: LarkClient, on_message, connected) -> bool:
        socket = asyncio.create_task(client.connect_websocket(on_message, on_connected=connected))
        scope_change = asyncio.create_task(self._scope_changed.wait())
        try:
            done, _ = await asyncio.wait((socket, scope_change), return_when=asyncio.FIRST_COMPLETED)
            if scope_change in done:
                return False
            await socket
            return True
        finally:
            socket.cancel()
            scope_change.cancel()
            await asyncio.gather(socket, scope_change, return_exceptions=True)

    # ---- 后台:补收、定时任务、每日回顾(都跑在 client.loop 上,和 dispatcher 同一个循环) ----
    TICK = 10                  # 常规后台检查间隔，单位为秒
    GROUP_POLL_INTERVAL = 5   # 指定群聊的主会话轮询间隔，单位为秒
    CATCHUP_EVERY = 900        # 兜底:每 15 分钟核对一次,补上长连接漏推的
    CATCHUP_MAX = 500          # 每轮最多补拉多少条
    CATCHUP_PER_CHAT = 200     # 每个会话最多补最近这么多条
    CATCHUP_SLACK = 300        # 本机和服务端的时钟可能差一点,定起点时往前多留 5 分钟
    TOPIC_CHECK_EVERY = 60     # 指定群聊时，每分钟检查一次最近话题
    TOPIC_CANDIDATES = 20      # 每个群每轮检查最近的 20 个话题或可能开启话题的根消息
    TOPIC_MESSAGES = 50        # 每次最多补收一个话题的 50 条回复

    async def _background_loop(self) -> None:
        if self.dispatcher:
            try:
                await self.dispatcher.restore()
            except Exception as e:
                self.log.warning(f'恢复上次没处理完的消息失败: {e}')
        last_check = time.time()
        last_topic_check = 0
        last_maintenance = time.monotonic()
        while True:
            await asyncio.sleep(self.GROUP_POLL_INTERVAL if self._selected_chats() else self.TICK)
            try:
                interval = self.CATCHUP_EVERY if self._selected_chats() is None else self.GROUP_POLL_INTERVAL
                if self._catchup_from is not None and self.state == 'running':
                    since, self._catchup_from = self._catchup_from, None
                    await self._catch_up(since)
                    last_check = time.time()
                elif time.time() - last_check >= interval and self.state == 'running':
                    await self._catch_up(last_check - 60)
                    last_check = time.time()
                selected = self._selected_chats()
                if selected and self.state == 'running' and time.time() - last_topic_check >= self.TOPIC_CHECK_EVERY:
                    await self._catch_up_topics(selected)
                    last_topic_check = time.time()
                maintenance_time = time.monotonic()
                if self.dispatcher and maintenance_time - last_maintenance >= self.TICK:
                    last_maintenance = maintenance_time
                    await self._run_due_tasks()
                    await self._maybe_review()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.log.warning(f'后台任务出错: {e}')

    async def _catch_up(self, since: float) -> None:
        """核对 since 之后有更新的会话,把 WS 没推到的消息拉回来入库(太久以前的只入库不回复)。
        每个会话从 since 之前本地最后一条往后数,只拉本地缺的 position。"""
        st, client = self.storage, self.client
        selected = self._selected_chats()
        chats = await asyncio.to_thread(client.feed_chats, since - 60) if selected is None else sorted(selected)
        chats = [chat_id for chat_id in chats if self._listens_to(chat_id)]
        if not chats:
            return
        latest = await asyncio.to_thread(client.last_positions, chats, groups_only=selected is not None)
        todo = []
        for chat_id, server_pos in latest.items():
            base, have = st.catchup_range(chat_id, since - self.CATCHUP_SLACK)
            # 本地没有更早记录的会话(断线期间新出现的)只补最近几条
            start = max(base + 1 if base else server_pos - 19, server_pos - self.CATCHUP_PER_CHAT + 1, 1)
            missing = [p for p in range(start, server_pos + 1) if p not in have]
            if missing:
                todo.append((chat_id, missing))
        budget, got = self.CATCHUP_MAX, 0
        for chat_id, missing in sorted(todo, key=lambda t: len(t[1])):
            missing = missing[-budget:]
            for i in range(0, len(missing), 50):
                if not self._listens_to(chat_id):
                    break
                msgs = await asyncio.to_thread(client.pull_history, chat_id, missing[i:i + 50])
                for m in msgs:
                    if m.get('from_id') and await self._on_message(m, catchup=True):
                        got += 1
            budget -= len(missing)
            if budget <= 0:
                break
        if got:
            self.log.info(f'从指定群拉取了 {got} 条消息' if selected is not None else f'补收到 {got} 条长连接没推送的消息')

    async def _catch_up_topics(self, selected: frozenset[str]) -> None:
        """只查询当前选中群中已遇到的根消息，使用独立话题位置避免影响群聊已读位置。"""
        client, st = self.client, self.storage
        self._topic_positions = {chat: positions for chat, positions in self._topic_positions.items() if chat in selected}
        for chat_id in sorted(selected):
            if self._selected_chats() != selected:
                return
            if st.get_chat_type(chat_id) not in (2, 3):  # 本地消息确认过群聊类型
                continue
            ids = st.recent_topic_candidates(chat_id, self.TOPIC_CANDIDATES)
            threads = await asyncio.to_thread(client.get_threads_info, ids)
            previous = self._topic_positions.get(chat_id, {})
            checkpoints = {}
            for thread_id, thread in threads.items():
                if self._selected_chats() != selected:
                    return
                if str(thread.get('channelId') or chat_id) != chat_id:
                    continue
                last = int(thread.get('lastVisibleMessagePosition') or thread.get('lastMessagePosition') or 0)
                after = previous.get(thread_id, 0)
                if last > after:
                    messages, _ = await asyncio.to_thread(
                        client.pull_thread_history, chat_id, thread_id, self.TOPIC_MESSAGES,
                        thread=thread, after_position=after,
                    )
                    for msg in messages:
                        if msg.get('from_id'):
                            await self._on_message(msg, catchup=True)
                checkpoints[thread_id] = last
            self._topic_positions[chat_id] = checkpoints

    async def _run_due_tasks(self):
        now = datetime.now()
        for task in self.storage.task_list():
            verdict = tasks.due(task, now)
            if verdict == 'expire':
                self.storage.task_remove(task.id)
                self.log.info(f'定时任务 #{task.id} 已过期超过 1 小时,不再执行: {task.content[:40]}')
            elif verdict == 'run':
                if task.kind == 'daily':
                    self.storage.task_reschedule(task.id, int(tasks.next_daily(task.daily_at, now).timestamp()))
                else:
                    self.storage.task_remove(task.id)
                self.log.info(f'定时任务 #{task.id} 到点: {task.content[:40]}')
                await self.dispatcher.enqueue_task(task)

    async def _maybe_review(self):
        """每日回顾:到了设定的时间、一小时内、今天还没做过。账号那会儿没在运行就跳过,不补。"""
        at = self.cfg.get('memory_review_at') or ''
        if not (self.cfg.get('memory_enabled') and at):
            return
        try:
            due_at = datetime.combine(date.today(), datetime.strptime(at, '%H:%M').time())
        except ValueError:
            return
        now = datetime.now()
        state = accounts.read_meta(self.account_id).get('memory_review_last') or ''
        if due_at <= now < due_at + timedelta(hours=1) and state != date.today().isoformat():
            accounts.update_meta(self.account_id, memory_review_last=date.today().isoformat())
            await self._run_review()

    async def _run_review(self) -> str:
        transcript = memory.review_transcript(self.storage, int(time.time()) - 86400, self._auth.user_id, self._selected_chats())
        if not transcript:
            self.log.info('每日回顾: 最近 24 小时没有聊天,跳过')
            return 'empty'
        if not await self.dispatcher.enqueue_review(transcript):
            self.log.info('每日回顾: 上一次还没结束,这次跳过')
            return 'busy'
        self.log.info('开始每日回顾,整理长期记忆')
        return 'started'

    async def _deny(self, msg: dict, reply_fn):
        """名单外的人触发了 agent:回一句设置好的话。上一条刚回过同样的话就不再回,免得和对方的自动回复来回刷。"""
        text = (self.cfg.get('deny_reply') or '').strip()
        chat_id = str(msg['chat_id'])
        if not text or self.storage.last_out_content(chat_id) == text:
            return
        anchor = msg.get('anchor') or ''
        await reply_fn(chat_id, text, anchor or None, None if anchor else msg.get('msg_id'))

    def _ack(self, msg: dict):
        """收到要处理的消息先点个 👌。注意:点在别人的消息上,那条消息会变成已读。"""
        if not (self.cfg.get('ack_reaction') and msg.get('msg_id')):
            return

        async def go():
            try:
                await asyncio.to_thread(self.client.add_reaction, msg['msg_id'])
            except Exception as e:
                self.log.debug(f'点 👌 失败: {e}')
        asyncio.ensure_future(go())
