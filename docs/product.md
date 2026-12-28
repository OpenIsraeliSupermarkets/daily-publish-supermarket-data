# Product: daily-publish-supermarket-data

**Status:** first draft, Dec 28, written from the repo's README and what is
known of the system; Sefi corrects it. **Kept by:** the releaser, at each
release, from the product-manager's decision on the issue (see root's
`product/vision.md`, "Product docs"). A bug is a promise below that doesn't
hold; anything else is a feature.

## Customers

| Customer | Reaches it through | What they rely on |
|---|---|---|
| Researchers and the public | the Kaggle dataset `erlichsefi/israeli-supermarkets-2024` | a full day of every chain's files, published daily |
| data-playground (parent service) | Kafka topics, through the production compose | live rows soon after a chain publishes |
| Sefi | Grafana and the README charts | to see each cycle and each failed operation |

## What it promises

- **Scraping follows today:** each cycle downloads today's files from every chain; the exception is the first cycle after midnight, which first does one catch-up scrape of the day not yet published.
- **Daily publish:** a new Kaggle version is published once a day; the exception is a failed publish, which retries without blocking scraping.
- **Kaggle CSVs:** a blank cell means "same as the row above", in every column.
- **Live rows:** every parsed row goes to Kafka, which keeps it for its retention period (12 hours today).

## Changed

| Date | Issue | What changed for the customer |
|---|---|---|
| 2026-12-28 | first draft | none: this describes what runs today |
