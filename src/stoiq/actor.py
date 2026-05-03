from stoiq.message import Message


class Actor:
    def __init__(
        self,
        name: str,
        function,
        *,
        max_retries: int,
        retry_delay_seconds: float,
    ) -> None:
        self.name = name
        self._function = function
        self.max_retries = max_retries
        self.retry_delay_seconds = retry_delay_seconds

    @property
    def retry_delay_ms(self) -> int:
        return max(0, int(self.retry_delay_seconds * 1000))

    async def handle_message(self, message: Message) -> None:
        await self._function(*message.args, **message.kwargs)
