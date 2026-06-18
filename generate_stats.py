"""
generate_stats.py — Pre‑deployment script that computes population statistics
for VADER compound scores on a sample dataset.

Output
------
Writes ``stats.json`` with keys:
  - mean, std, min, max, count, variance, description

Usage
-----
    python generate_stats.py
"""

import json
import logging
import math

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ── Sample corpus ──────────────────────────────────────────────────────────
CORPUS = [
    "This product is absolutely amazing, I love it!",
    "Terrible experience, worst purchase ever.",
    "It's okay, nothing special but gets the job done.",
    "Absolutely fantastic service, highly recommend!",
    "I'm so disappointed, this is a scam.",
    "Pretty good quality for the price.",
    "Worst customer support I've ever dealt with.",
    "Great value and fast shipping!",
    "Not bad, but could be way better.",
    "I hate how complicated this is to set up.",
    "Incredible! Exceeded all my expectations.",
    "Meh, it's fine I guess.",
    "Why does this keep breaking? So frustrating!",
    "Perfect, just what I needed!",
    "Don't waste your money on this garbage.",
    "Really useful and well designed.",
    "Horrible, broken on arrival.",
    "Decent product, average quality.",
    "I'm thrilled with my purchase, thank you!",
    "Awful customer service, very rude staff.",
    "The battery life on this laptop is outstanding.",
    "This app crashes constantly, completely unusable.",
    "Decent quality but overpriced for what you get.",
    "Best decision I ever made, totally worth it.",
    "I regret buying this, what a waste of money.",
    "Delivery was prompt and packaging was secure.",
    "The instructions are impossible to follow.",
    "Beautiful design and intuitive interface!",
    "Cheap materials that broke within a week.",
    "Exceedingly poor build quality, do not buy.",
    "Customer support resolved my issue instantly!",
    "Took forever to arrive and then didn't fit.",
    "Very comfortable and stylish, love the fit.",
    "The taste is awful, I couldn't finish it.",
    "Superb craftsmanship, will buy again.",
    "Extremely loud and annoying, do not recommend.",
    "Sleek, modern, and functions perfectly.",
    "Came damaged, had to return immediately.",
    "Works exactly as described, no complaints.",
    "This is the worst thing I have ever purchased.",
    "Five stars, seller was very accommodating.",
    "Difficult to clean, poor surface finish.",
    "Exactly what I was looking for, very happy.",
    "Misleading product description, total letdown.",
    "Sturdy and reliable, good investment.",
    "Disgusting quality, fell apart in my hands.",
    "Amazing results after just one week of use!",
    "Overhyped and underdelivered, disappointed.",
    "Compact and efficient, saves so much space.",
    "The smell is unbearable, had to throw away.",
    "Excellent value for money, highly recommend!",
    "Very poor customer experience overall.",
    "Lightweight and portable, perfect for travel.",
    "Completely defective out of the box.",
    "My kids love this, hours of entertainment.",
    "Waste of money, do not fall for the hype.",
    "Top notch quality, arrived earlier than expected.",
    "Unnecessarily complicated setup process.",
    "Pleasantly surprised by the quality.",
    "Not worth the hype, average at best.",
    "Breaks easily, very fragile construction.",
    "Fantastic customer service, very helpful.",
    "The color faded after first wash, terrible.",
    "Exceeded my expectations in every way.",
    "Too expensive for what it offers.",
    "Simple to use and works flawlessly.",
    "I want my money back, this is terrible.",
    "Gorgeous design, gets compliments everywhere!",
    "Poorly packaged, arrived scratched.",
    "Highly efficient and cost effective, love it!",
    "The worst online shopping experience ever.",
    "Good enough for daily use, no issues so far.",
    "This is a rip off, pure and simple.",
    "I'm extremely satisfied with this purchase.",
    "Nothing but problems since day one.",
    "Solid build, intuitive controls, recommended.",
    "Refund process was a nightmare, avoid.",
    "Better than expected, pleasantly surprised.",
    "Just awful in every possible way.",
    "Excellent build quality, very durable.",
    "Inconsistent performance, sometimes works sometimes doesn't.",
    "One of the best purchases I have ever made!",
    "False advertising, not as described.",
    "Seems well made, time will tell.",
    "I hate it, complete garbage product.",
    "Very reliable, would definitely recommend.",
    "The customer service is atrocious.",
    "Innovative product that actually works!",
    "Subpar performance, expected much more.",
    "Overall happy with the purchase.",
    "Terrible quality, save your money.",
    "Love this brand, always consistent quality.",
    "Not what I ordered, very frustrating.",
    "Very impressed with the build quality.",
    "Horrendous experience, never again.",
    "Works great, very satisfied with the result.",
    "Cheaply made and overpriced, avoid at all costs.",
    "Pleasant experience from start to finish.",
    "This is terrible, I want a refund immediately.",
    "Exquisite taste and premium feel.",
    "The quality control is severely lacking.",
    "Fantastic product, will order more.",
    "Absolute nightmare to assemble.",
    "Very nice, exactly as pictured.",
    "I am so angry about this purchase.",
]


def compute_population_stats(corpus: list[str]) -> dict:
    """Compute VADER compound scores for *corpus* and return summary stats."""
    analyzer = SentimentIntensityAnalyzer()
    scores: list[float] = []

    for text in corpus:
        vs = analyzer.polarity_scores(text)
        scores.append(vs["compound"])

    n = len(scores)
    if n == 0:
        return {"mean": 0, "std": 1, "min": -1, "max": 1, "count": 0}

    mean = sum(scores) / n
    variance = sum((s - mean) ** 2 for s in scores) / n
    std = math.sqrt(variance)
    min_s = min(scores)
    max_s = max(scores)

    logger.info(
        "Population stats — count=%d  mean=%.6f  std=%.6f  min=%.4f  max=%.4f",
        n, mean, std, min_s, max_s,
    )

    return {
        "mean": round(mean, 6),
        "std": round(std, 6),
        "min": round(min_s, 4),
        "max": round(max_s, 4),
        "count": n,
        "variance": round(variance, 6),
        "description": "VADER compound-score population statistics for Z‑score normalisation",
    }


if __name__ == "__main__":
    stats = compute_population_stats(CORPUS)
    with open("stats.json", "w") as f:
        json.dump(stats, f, indent=2)
    logger.info("Written stats.json → %s", json.dumps(stats, indent=2))