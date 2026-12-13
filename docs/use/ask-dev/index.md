---
page_id: use-ask-dev
summary: Open Ask Dev, ask an engineering question, read the answer with its evidence and limits, and manage your conversations.
content_type: task-guide
owner: product-analytics
source_of_truth:
  - docs/admin/ask-dev/index.md
applicability: current
lifecycle: active
---

# Ask Dev: ask a question and read the answer

Ask Dev takes an engineering question in plain words, investigates it across the data Dev Health already holds, and returns an explanation with its evidence, its limits, and what is missing.
{: .fc-page-lede }

!!! warning "Availability"
    Ask Dev is built but is **not turned on in production today**. It appears only in a deployment where an administrator has enabled it for your organization, and only when the Dev Health web app is configured to reach the Ask Dev service. If you do not see it, it is not enabled for you. See [Turn on Ask Dev](../../admin/ask-dev/index.md) for what an administrator needs. This page describes the behavior that is built; it makes no promise about when it will be available to you.

## Before you begin

- You are signed in, and your organization has Ask Dev enabled.
- You are not impersonating another user. Ask Dev is hidden while you impersonate.
- Ask Dev is not offered on sign-in and marketing pages, the platform validation page, or the Agent Context explorer.
- Your access is checked on every question. Ask Dev answers only from data you are allowed to see.

## 1. Open Ask Dev

Use any of these:

- the **Open Ask Dev** button in the top bar (the Full Chaos logo), which opens a side panel;
- the shortcut Ctrl+J (Cmd+J on macOS);
- the command palette;
- the **Ask Dev** row in the left navigation, which opens the full page at `/dev`;
- **Open full page** in the side panel, which moves the conversation to the full page.

![The top bar with the Open Ask Dev button, the Full Chaos logo, between the search box and the Sources button.](../../assets/ask-dev/use-ask-dev-top-bar-button.png)

The side panel opens beside the page you are on, with a box for your question and a **History** button.

![The Ask Dev side panel open beside the Home page, with an empty conversation and the question box at the bottom.](../../assets/ask-dev/use-ask-dev-side-panel.png)

The full page shows the same conversation with a conversation list on the left and room for wide answers.

![The Ask Dev full page with the conversation list on the left, an empty conversation in the middle, and a sources area on the right.](../../assets/ask-dev/use-ask-dev-full-page.png)

## 2. Ask a question

Type in the box that reads "Ask about a project, a repository, a team…". A question can be up to 8,000 characters.

Ask Dev handles questions of these kinds: status, completion forecast, investment, comparison, cohort ranking, quadrant, sankey and sunburst views. The comparison table, quadrant, sunburst and sankey views are each turned on per deployment, so your deployment may not show them. It does not rank people against each other.

### Page context

On some pages Ask Dev offers a removable chip for what the page shows, such as one repository or one team. Chips appear only where an administrator has also enabled contextual entry points. A chip is a hint, not a limit: nothing is sent when you open the panel, only the entity identifiers go with your next question, and you can remove the chip first. Filters, the time window, your role, and people are never sent.

![The Ask Dev side panel on the Flow page with a Context from this page chip that reads Organization: My Organization and has a remove button.](../../assets/ask-dev/use-ask-dev-page-context-chip.png)

## 3. Read the answer

An answer can contain:

- an explanation in plain words, with the main drivers and findings;
- **evidence** you can open in a drawer, so you can check the claim against the source records;
- **Coverage** and **Limitations**, which say what the answer could and could not use;
- one **Missing data** sentence when data is absent. Missing data is not the same as zero, and Ask Dev does not treat it as healthy;
- an **AI-written** badge whenever a model wrote part of the analysis;
- a chart, table or other view, only when the question calls for one.

An answer opens with its labels and a short answer, then the view the question calls for.

![An Ask Dev answer on the full page with the Partial answer and AI-written labels, a one-line answer, and the start of a metrics view for one repository.](../../assets/ask-dev/use-ask-dev-answer.png)

Further down, Coverage says which sources the answer used and its evidence window, and Limitations says what the answer could not establish.

![The Coverage, Completeness and Limitations sections of an answer, with the sources used, the evidence window, and what limits the answer.](../../assets/ask-dev/use-ask-dev-answer-coverage.png)

Select an evidence reference to open it in the Evidence & Context drawer.

![The Evidence & Context drawer open for one repository reference, with what was observed and when.](../../assets/ask-dev/use-ask-dev-evidence-drawer.png)

Ask Dev words its explanations as what the evidence *appears* or *suggests*. Check the evidence before you act on it.

## 4. Follow up, retry and stop

- Ask a follow-up in the same conversation.
- **Try again** repeats a question that failed.
- Stopping a running question is available only in deployments that have turned on stopping. If you do not see a stop control, your deployment has not.
- Rate **Correct?** and **Useful?** on an answer with yes or no.

## 5. Manage conversations

Your history lists your conversations. Select **History** in the side panel to see it. You can reopen one or delete it. Deleting cannot be undone, and it does not stop a question that is still running. Renaming a conversation is not available.

![The Ask Dev side panel showing the History view, with a Back to conversation button, a New conversation button and a message that no repository is available.](../../assets/ask-dev/use-ask-dev-history.png)

Retention is a per-conversation tier of 0 days or 30 days. A conversation from the web app uses the service default, which is 0 days: the content is meant to be removed 24 hours after its last turn. An expired conversation is not served on any read; the stored rows are removed only where the operator has turned on the Ask Dev service's retention cleanup job, and the web app does not request the 30-day tier. Do not rely on a conversation being kept.

## If it does not work

| You see | What it means |
| --- | --- |
| No Ask Dev button | Ask Dev is not enabled for your organization, you are impersonating, or the page is excluded. |
| "Too many questions in a short time" | You hit the per-user limit. Wait a moment and ask again. |
| "Your organization has used this month's Ask Dev allowance" | The monthly allowance is spent. An administrator can ask the platform owner about it. |
| "No repository is available to you here" | Your organization has no repository you may use. Connect a repository, or ask an administrator for access to one. |
| "Ask Dev cannot stream answers on this deployment right now" | Streaming is off in this deployment. Contact your administrator. |
| "Ask Dev is not available for this organization" | Ask Dev is not enabled for your organization. Ask an administrator. |
| "Ask Dev is not available in this session" | Ask Dev refused your access. Sign in again with your own account, or ask an administrator to add you to this organization. |

## Related information

- [Investment](../investment/index.md)
- [Turn on Ask Dev](../../admin/ask-dev/index.md)
- [Privacy and telemetry](../../admin/security-and-audit/privacy.md)
