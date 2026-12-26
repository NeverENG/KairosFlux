"""Call a local KairosFlux skill with the optional a2a-sdk==1.4.1 client."""

import argparse
import asyncio
import json
import uuid

from a2a import types
from a2a.client import ClientConfig, ClientFactory
from google.protobuf.json_format import MessageToDict, ParseDict


async def run(args):
    config = ClientConfig(
        streaming=False,
        supported_protocol_bindings=["HTTP+JSON"],
        accepted_output_modes=["application/json"],
    )
    client = await ClientFactory(config).create_from_url(args.url)
    async with client:
        request = ParseDict(
            {
                "message": {
                    "messageId": str(uuid.uuid4()),
                    "role": "ROLE_USER",
                    "parts": [{"data": {"skill": args.skill, "input": args.input}}],
                }
            },
            types.SendMessageRequest(),
        )
        async for response in client.send_message(request):
            print(json.dumps(MessageToDict(response), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("skill")
    parser.add_argument("input", type=json.loads, help="JSON object")
    parser.add_argument("--url", default="http://127.0.0.1:18080")
    asyncio.run(run(parser.parse_args()))
