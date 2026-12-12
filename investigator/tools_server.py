"""Only these two read operations are exposed over MCP stdio."""

import json
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

from store import retrieve, snapshot

server = FastMCP("incident-evidence")
readonly = ToolAnnotations(readOnlyHint=True, destructiveHint=False)


@server.tool(annotations=readonly)
def recent_signals(service: str) -> str:
    """Read recent error counts, samples, deployment and metric evidence for one service."""
    return json.dumps(snapshot(service))


@server.tool(annotations=readonly)
def find_runbooks(query: str) -> str:
    """Retrieve the top three manual IDs by lexical and vector rank fusion."""
    return json.dumps(retrieve(query[:2500]))


if __name__ == "__main__":
    server.run(transport="stdio")
