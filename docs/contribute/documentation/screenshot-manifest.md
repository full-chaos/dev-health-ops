---
page_id: con-doc-screenshot-manifest
summary: "The record behind each published product screenshot: purpose, source, revision, sanitization, owner, and review trigger."
content_type: reference
owner: documentation
source_of_truth:
  - docs/assets/
applicability: current
lifecycle: active
---

# Screenshot manifest

Each published product screenshot has one row here. Add a row when you add a screenshot, and update it when you replace the image. See [Editorial and accessibility style](style-guide.md) for the rules every visual follows.

## Ask Dev

These screenshots come from one local test deployment with Ask Dev enabled. They show the light theme at a viewport of 1440 by 900 pixels, cropped to the task. The deployment holds a newly created account with an empty organization named My Organization, so no screenshot shows customer data. Nothing was sent to Ask Dev while capturing them.

Product revision: the web app image sha256:ed3662a06ede, the API image sha256:5d4bc6d0f4a1, and the Ask Dev service image sha256:2828ca789a7b.

The three answer screenshots come from the same deployment, signed in to a test organization that holds the product team's own public repository data, so they show no customer data. They show one stored answer, reopened after the question ran, at a width of 1440 pixels, cropped to the answer or the evidence drawer.

| File | Page | Reader purpose | Sanitization | Owner | Review trigger |
| --- | --- | --- | --- | --- | --- |
| `assets/ask-dev/use-ask-dev-top-bar-button.png` | [Ask a question in Ask Dev](../../use/ask-dev/index.md) | Find the Open Ask Dev button. | Cropped to the top bar; no account name shown. | product-analytics | The top bar layout or the button changes. |
| `assets/ask-dev/use-ask-dev-side-panel.png` | [Ask a question in Ask Dev](../../use/ask-dev/index.md) | Recognize the side panel and its question box. | Cropped to exclude the left navigation and account name. | product-analytics | The panel layout or its copy changes. |
| `assets/ask-dev/use-ask-dev-full-page.png` | [Ask a question in Ask Dev](../../use/ask-dev/index.md) | Recognize the full page at `/dev`. | Cropped to exclude the left navigation and account name. | product-analytics | The full page layout or its copy changes. |
| `assets/ask-dev/use-ask-dev-page-context-chip.png` | [Ask a question in Ask Dev](../../use/ask-dev/index.md) | Recognize the removable page-context chip. | Cropped to exclude the left navigation and account name. | product-analytics | The chip, its copy, or the pages that offer it change. |
| `assets/ask-dev/use-ask-dev-history.png` | [Ask a question in Ask Dev](../../use/ask-dev/index.md) | Find the conversation history. | Cropped to exclude the left navigation and account name. | product-analytics | The history view or its copy changes. |
| `assets/ask-dev/use-ask-dev-answer.png` | [Ask a question in Ask Dev](../../use/ask-dev/index.md) | Recognize an answer, its labels, and its view. | Cropped to the answer; no account name, navigation, or conversation list shown. | product-analytics | The answer layout, its labels, or its copy change. |
| `assets/ask-dev/use-ask-dev-answer-coverage.png` | [Ask a question in Ask Dev](../../use/ask-dev/index.md) | Find Coverage and Limitations in an answer. | Cropped to the answer; no account name, navigation, or conversation list shown. | product-analytics | The Coverage, Completeness, or Limitations sections change. |
| `assets/ask-dev/use-ask-dev-evidence-drawer.png` | [Ask a question in Ask Dev](../../use/ask-dev/index.md) | Open evidence from an answer. | Cropped to the drawer. | product-analytics | The evidence drawer or its copy changes. |
