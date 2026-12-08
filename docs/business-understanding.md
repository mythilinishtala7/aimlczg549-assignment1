# Activity 1.1 — Business Understanding

## The problem

Airbnb hosts set their own nightly price, with no reliable guidance. Price too
high and the listing sits empty; too low and the host leaves money on the table
every single night. The platform itself has the same problem in reverse: badly
priced inventory depresses booking conversion and search quality.

For a new host the difficulty is acute — there is no booking history to learn
from, so the first price is effectively a guess.

**Stakeholder:** a revenue-management or host-tools team at a short-term rental
marketplace, building a "suggested price" feature.

**Decision the analysis informs:** what nightly rate to recommend for a listing,
given only the attributes known at listing-creation time — location, room type,
minimum-stay policy and availability.

## Why this is a data science problem

The relationship between listing attributes and price is not expressible as a
rule. A private room in Manhattan can out-earn an entire apartment in Staten
Island; the same apartment is worth different amounts six blocks apart. The
mapping is non-linear, interaction-heavy, and varies across 221 neighbourhoods —
precisely the regime where a learned model beats a pricing table.

## Cost of error

Asymmetric, which matters for how the model should be tuned:

- **Over-estimate** → listing stays unbooked. The host loses 100% of potential
  revenue for those nights.
- **Under-estimate** → listing books quickly but below market. The host loses
  the margin, not the booking.

Under-pricing is the cheaper mistake, so a production system would bias
recommendations slightly low.

## Success criteria

| Criterion | Measure |
|---|---|
| Analytical | Identify which listing attributes actually drive price, with evidence |
| Operational | Pipeline refreshes unattended, with every run auditable |
| Data quality | No missing values reach the model; no invalid rows analysed |

## Findings

The pipeline answers the analytical question directly:

1. **Room type matters most, then location.** Shuffling room type on unseen
   listings lowers the model's R² by 0.61; shuffling all location columns
   together lowers it by 0.38. Availability (0.10) and minimum stay (0.05)
   matter much less.

2. **No single number predicts price.** The strongest correlation between price
   and any numeric feature is longitude at r = −0.15. Linear methods on these
   raw features would perform poorly; the signal lives in interactions.

3. **Room type is the strongest categorical signal.** Median nightly price is
   $160 for an entire home, $70 for a private room, $45 for a shared room — a
   3.5× spread.

4. **A fifth of listings have never been reviewed.** 10,052 rows have no
   `reviews_per_month`, all with zero reviews, so the pipeline records them as
   0. New listings are exactly the population the pricing feature most needs to
   serve, which is why the price model uses no review data.

## How good is the price model

Judged on 20% of listings it never saw, predicting log price:

| Measure | Value |
|---|---|
| R² on training listings | 0.74 |
| R² on unseen listings | 0.57 |
| Average error | $57 per night |
| Average error when always guessing the median | $83 per night |

This is enough to show what drives price, not to set prices unaided. Measured
in dollars rather than log price, R² is only about 0.17, because a few very
expensive listings are badly under-predicted.

## Dataset

| | |
|---|---|
| Source | Kaggle — `dgomonov/new-york-city-airbnb-open-data` |
| Records | 48,895 listings (48,884 after cleaning) |
| Features | 16 columns: location, room type, price, reviews, availability |
| Coverage | All five NYC boroughs, 221 neighbourhoods |
| Target | `price` — nightly rate in USD |

Sufficient for a meaningful experiment: ~49k rows is enough to train and
validate a model, the feature mix spans numeric and categorical, and it carries
genuine missing values rather than synthetic ones.
