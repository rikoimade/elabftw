---
sidebar_position: 8
title: Lab Assistant Chat
---

# Lab Assistant Chat

The **Lab Assistant** is a global, context-aware floating chat panel available across eLabFTW for authenticated users. It helps you query, summarize, and navigate your experiments, resources, links, statuses, and folders without leaving your current page.

## Opening and using the chat

- Click the floating chat button in the bottom-right corner of any page, or press `Alt+/` to toggle the panel.
- Press `Enter` to send a message, `Shift+Enter` for a new line, and `Escape` to close the settings view or chat panel.
- Use the header buttons to:
  - **Provider & model settings** (sliders icon or the provider/model pill): switch AI servers, pick models, or configure a custom provider.
  - **Expand / Compact view**: resize the panel for longer conversations.
  - **New chat**: clear the current browser conversation history.

Conversations and provider preferences are stored locally in your browser (`localStorage`), scoped separately per user ID and team ID.

## Automatic page & graph context

When **Include page context** is active (shown as the pill under the header):

- On an **Experiment** or **Resource** page, the assistant automatically attaches that entry's metadata, tags, full text excerpt, and incoming/outgoing links.
- On the **Relation Graph** (`graph.php`), selecting one or more nodes updates the chat context dynamically so you can ask about the selected entries.
- Click the context pill at any time to detach or re-attach page context.

Assistant replies include clickable **reference cards** that jump directly to the referenced experiments or resources.

## AI Providers & Models

Open **Provider & model settings** from the chat header to choose how the assistant runs:

### 1. Preset LAN Ollama nodes

Three Ollama servers are preconfigured and probed automatically in parallel (`GET /api/tags`):

| Provider ID | Endpoint |
| --- | --- |
| `one-north` | `http://172.20.69.81:11434` |
| `two-north` | `http://172.20.69.69:11434` |
| `three-north` | `http://172.20.68.250:11434` |

- Each card shows live reachability and the number of installed chat models (embedding-only models are filtered out automatically).
- The first reachable node is selected automatically if you have not saved a preference yet.
- Switch models at any time via the **Model** dropdown or click the refresh button to re-probe.

### 2. Custom provider (user-specified)

Select **Custom provider** to connect your own endpoint:

- **Protocol**: choose **OpenAI-compatible** (`/chat/completions` + `/models`) or **Ollama** (`/api/chat` + `/api/tags`).
- **Base URL**: any valid `http://` or `https://` URL (e.g., `https://api.openai.com/v1`, a LiteLLM/vLLM gateway, or another Ollama host).
- **API key (optional)**: stored only in your browser's `localStorage` and forwarded per request in the JSON payload; it is never saved in the eLabFTW database.
- **Model & Fetch models**: enter a model name manually or click **Fetch models** to test connectivity and pick from the provider's model list.

### 3. Server-wide default (Sysadmin environment variables)

Administrators can optionally configure a server-level OpenAI-compatible default on the `elabftw` container:

```bash
ELAB_AI_API_URL=https://api.openai.com/v1
ELAB_AI_API_KEY=sk-...
ELAB_AI_MODEL=gpt-4o-mini
# Optional custom instructions:
ELAB_AI_SYSTEM_PROMPT=...
```

When `ELAB_AI_API_URL` is set, a **Server Default** (`env`) provider card appears and becomes the default.

### 4. Built-in (Offline) mode

Select **Built-in (Offline)** to run without any external LLM. It supports permission-filtered commands directly in PHP:

- **Summarize this entry** — metadata, tags, link counts, and excerpt of the active entry or selected graph nodes.
- **Show linked entries** — incoming and outgoing links.
- **Status queries** — e.g. *"which experiments do I need to redo?"*, *"failed experiments"*, *"running experiments"*.
- **Recent entries** — latest team or personal (`my`) experiments and resources.
- **List folders** — team folder hierarchy and entry counts.
- **Search `<keyword>`** — matches title, body, custom ID, status, category, folder, owner, and tags.

## Intelligent querying & read-only tools

When using an LLM provider, the backend exposes four **read-only, server-side tools** so the model can query your live notebook accurately instead of guessing:

| Tool | Purpose |
| --- | --- |
| `search_entries` | Filter readable experiments/resources by `type`, `status`, `category`, `folder`, `tag`, `date_from`/`date_to`, `only_mine`, and free-text `query`. |
| `get_entry_details` | Read full metadata, tags, and content excerpt for a specific readable entry by ID. |
| `get_entry_links` | Inspect readable incoming and outgoing links for an entry. |
| `list_workspace_metadata` | List the current team's folders, experiment statuses/categories, and resource statuses/categories. |

Example questions:

- *"Which experiment do I need to redo?"* — checks your own entries with status **Need to be redone** first; if you have none, distinguishes clearly between your own entries (0) and any readable team entries with that status.
- *"Summarize this entry and suggest next steps."*
- *"Which resources are linked to my failed experiments?"*
- *"List my team folders."*

If you select a model that does not support tool calling (for example, `tinyllama`), the backend detects the HTTP `400`/`422` response and automatically retries without tools using structured server-side pre-retrieval (status, ownership, and keyword matching).

## Security, privacy & isolation

- **Strict user & team isolation**: The LLM never writes SQL and cannot override user or team scope. Every database lookup runs server-side in `src/Models/Chat.php` bound to the authenticated session (`$this->requester`) and filtered through eLabFTW's `CanSqlBuilder` read-permission SQL. Private entries owned by teammates or entries in other teams are never returned — even if directly requested by ID.
- **Authenticated users only**: Anonymous users receive `403 Forbidden` on `/api/v2/chat`.
- **URL validation**: Custom provider URLs must use `http://` or `https://` with a valid hostname.
- **Data boundary**:
  - Using the **Built-in** mode keeps all processing inside the eLabFTW container.
  - Using the preset **Ollama** nodes (`one-north`, `two-north`, `three-north`) keeps readable context on your local network.
  - Using a **Custom provider** pointing to an external/cloud API sends only the readable context relevant to your prompt to that endpoint.

## REST API v2

The feature is exposed through `/api/v2/chat` (see `apidoc/v2/paths/chat.yaml`):

- `GET /api/v2/chat` — returns current status, default provider/model, and live-probed preset Ollama providers with their discovered chat models.
- `POST /api/v2/chat` — sends a chat turn (`message`, optional `history`, `context`, and `provider`) or lists models for a preset/custom provider (`operation: "list_models"`).
