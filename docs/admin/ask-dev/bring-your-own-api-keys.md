---
page_id: admin-ask-dev-bring-your-own-api-keys
summary: Save your own model provider API key so Ask Dev and MCP investigations run on your account, and learn what is stored, what is billed to you, and how to remove it.
content_type: task-guide
owner: platform-product
source_of_truth:
  - internal/apiservice/admin/llmsettings.go
  - internal/apiservice/admin/llmsettings_categorize.go
  - internal/llmorgsettings/resolve.go
applicability: current
lifecycle: active
---

# Bring your own API keys

An organization administrator can save an API key from a model provider. Ask Dev and MCP investigations then run on that provider and are billed to your account at the provider.
{: .fc-page-lede }

## Before you begin

- Required role: an organization owner or administrator.
- Required plan: Team or higher, with the `byo_llm` feature enabled for the organization. Below Team the settings answer `402 feature_not_licensed`; with the feature off they answer `403 feature_not_enabled`.
- An API key from your provider. Create it in the provider's console, not from a chat or plan login.

## Providers

The **AI Setup > BYO LLM** page offers four providers: OpenAI, Anthropic, Gemini and Qwen.

OpenAI and Anthropic also support the readiness check described below.

### Anthropic credit-linked key

For Anthropic, use an Anthropic Console API key. It is billed to your own prepaid credit in the Anthropic Console. A Claude plan login (a Claude subscription) is not an API key and does not work here.

## Save your key

1. Open **Admin**, then **AI Setup > BYO LLM**.
2. Choose the provider.
3. Enter the model. The page can list the provider's models (see below); you can still type any model name.
4. Paste the API key. Leave **Base URL** empty unless you use a custom endpoint for that provider.
5. Save.

You can also save it through `PUT /api/v1/admin/llm-settings` with `provider`, `model`, `api_key` and optional `base_url`. A model is required.

| Field | What it does |
| --- | --- |
| `provider` | The provider name. |
| `model` | The model the default configuration uses. |
| `api_key` | The key. It is write-only: a later read returns it masked. |
| `base_url` | Optional custom endpoint. The service refuses an address its address guard does not allow, and a key placed in the URL. |

## Where the key is stored

The key is stored in the Dev Health settings of your organization, encrypted. The Ask Dev service holds no key store of its own: it reads your configuration from Dev Health when it needs it. The platform needs its settings encryption key (`SETTINGS_ENCRYPTION_KEY`) configured to read a saved key back.

## What uses your key

- Ask Dev and MCP investigations use the `investigate` purpose. With no override for that purpose they use your default configuration.
- Investment and work unit explanations use the `explain` purpose, the same way.
- You can set a different model for one purpose without saving the key again, when the provider is the same. A provider that differs needs its own key. See [Settings](../workspace/settings.md).
- Categorization stays on the platform model unless the organization turns on the categorize opt-in. The opt-in is on the same page, under **Categorization on your own model**. When on, categorization runs on your own provider and is billed to your account. Through the API it is `categorize_byo` on `PUT /api/v1/admin/llm-settings`.

## Check the key

- **Run preflight** on the page, or `POST /api/v1/admin/llm-settings/readiness`, checks the saved key. It runs for `openai` and `anthropic`; for another provider it answers `404`.
- `GET /api/v1/admin/llm-settings/models` lists the models the provider offers. With a saved key it marks the models your key can use as verified.

## Control the cost

- Set a monthly budget with `budget_limit_micro_usd`, or on the page. It does not apply to Ask Dev questions. See [Settings](../workspace/settings.md#byo-llm-budget).
- Provider charges for Ask Dev and MCP investigations appear in your provider account, not in Dev Health.
- For an Anthropic model you can turn on the prompt cache. It has its own price effect. See [Settings](../workspace/settings.md#prompt-cache-for-an-anthropic-model).

## Turn it off or remove it

- **Use your own model** turns your saved configuration off and on without deleting it. Ask Dev then uses the platform model only if the platform granted it to your organization; otherwise it is refused as `own_model_turned_off`.
- **ACR AI features** turns Ask Dev and MCP investigations off for the organization.
- Remove the key with the page's remove action, or `DELETE /api/v1/admin/llm-settings`. This removes the default configuration and the categorize opt-in. Removal works after a plan downgrade or with the feature switched off. Overrides are described in [Settings](../workspace/settings.md).

Each change to the own-model switch, the ACR AI features switch and the categorize opt-in writes an audit log entry.

## If something fails

See [Ask Dev model refusals](../troubleshooting/provider-connections.md) for the refusal codes, such as `missing_credentials` and `own_model_gate_closed`.

## Related information

- [Turn on Ask Dev](index.md)
- [Settings](../workspace/settings.md)
