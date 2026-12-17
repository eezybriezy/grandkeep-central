# Gemini API & Vertex AI

**Status on `grandkeep-hosted`:**
- `generativelanguage.googleapis.com`: Enabled
- `aiplatform.googleapis.com`: Enabled

## Current Keys on `grandkeep-hosted`
- `grandkeep-aiza-1` (`generativelanguage.googleapis.com`) → stashed in Secret Manager `grandkeep-aiza-key-1`
- `grandkeep-aiza-2` (`generativelanguage.googleapis.com`) → stashed in Secret Manager `grandkeep-aiza-key-2`

## Discovered Gemini & Vertex Integrations

### 1. `bifrost` (`core/providers/gemini`, `core/providers/vertex`, `handlers/integrations.go`)
- **Native support for both `gemini` (AI Studio / `AIza` keys) and `vertex` (Vertex AI service account / ADC)** alongside 40+ other providers (including local `ollama` / `vllm` / OpenAI-compatible `llama.cpp`).
- Exposes OpenAI-compatible (`/v1/chat/completions`, `/v1/responses`, `/v1/embeddings`, `/v1/images/*`, `/v1/batches*`) **and** native GenAI (`/genai/...` + GenAI passthrough) + Realtime/Live WebSockets (`/v1/live/sessions`).
- Supports `"env.<VAR_NAME>"` key indirection in `config.json` (can pull `grandkeep-aiza-key-1`/`2` from Secret Manager).

### 2. `studio-a2a-hook` (`server/gemini.ts`)
- Uses `@google/genai` `^3.9.0` with `GEMINI_API_KEY` and `User-Agent: 'aistudio-build'`.
- Hardcodes `model: 'gemini-4-hydrogen'` + `thinkingConfig` (`LOW | MEDIUM | HIGH`, `includeThoughts: true`) in `streamRustAssistant`.
- **Unification note:** Make model ID configurable via env/routing so it works seamlessly with standard `AIza` keys, Vertex AI, or `bifrost` virtual models.

### 3. `v1-gateway` (`src/main.rs`)
- `gemini://<host>` image generation (`gemini_image`) calls `v1beta/models/{model}:generateContent` with `x-goog-api-key` and `responseModalities: ["TEXT", "IMAGE"]`.
- **Unification note:** Superseded by `bifrost`'s built-in `gemini` / `vertex` providers.
