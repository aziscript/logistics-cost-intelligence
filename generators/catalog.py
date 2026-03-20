"""
Shared data catalog for the Logistics Cost Intelligence Platform.
Contains carrier definitions, rate cards, corridors, and cost-calculation utilities.
"""

# ---------------------------------------------------------------------------
# Carriers
# ---------------------------------------------------------------------------
CARRIERS: dict[str, dict] = {
    "SWIFT_ROAD": {
        "carrier_id": "SWIFT_ROAD",
        "carrier_name": "SwiftRoad Logistics",
        "modes": ["road"],
        "regions": ["West Africa", "Central Africa"],
    },
    "SKY_FREIGHT": {
        "carrier_id": "SKY_FREIGHT",
        "carrier_name": "SkyFreight Express",
        "modes": ["air"],
        "regions": ["Africa", "Europe", "Asia", "Americas"],
    },
    "OCEAN_LINK": {
        "carrier_id": "OCEAN_LINK",
        "carrier_name": "OceanLink Shipping",
        "modes": ["sea"],
        "regions": ["Africa", "Europe", "Asia", "Americas"],
    },
    "IRON_RAIL": {
        "carrier_id": "IRON_RAIL",
        "carrier_name": "IronRail Freight",
        "modes": ["rail"],
        "regions": ["East Africa", "Southern Africa"],
    },
    "MULTIMODE": {
        "carrier_id": "MULTIMODE",
        "carrier_name": "MultiMode Connect",
        "modes": ["road", "rail"],
        "regions": ["Africa"],
    },
    "PANAFRICA": {
        "carrier_id": "PANAFRICA",
        "carrier_name": "PanAfrica Cargo",
        "modes": ["road", "air"],
        "regions": ["Africa", "Middle East", "Europe"],
    },
}

# ---------------------------------------------------------------------------
# Rate cards: carrier_id → mode → rates
# base_rate: USD per kg (calibrated for intercontinental volumes at standard weight)
# ---------------------------------------------------------------------------
RATE_CARDS: dict[str, dict] = {
    "SWIFT_ROAD": {
        "road": {
            "base_rate": 1.20,
            "fuel_surcharge_pct": 0.15,
            "transit_min_days": 3,
            "transit_max_days": 8,
        },
    },
    "SKY_FREIGHT": {
        "air": {
            "base_rate": 5.50,
            "fuel_surcharge_pct": 0.35,
            "transit_min_days": 1,
            "transit_max_days": 3,
        },
    },
    "OCEAN_LINK": {
        "sea": {
            "base_rate": 0.18,
            "fuel_surcharge_pct": 0.10,
            "transit_min_days": 18,
            "transit_max_days": 45,
        },
    },
    "IRON_RAIL": {
        "rail": {
            "base_rate": 0.65,
            "fuel_surcharge_pct": 0.12,
            "transit_min_days": 7,
            "transit_max_days": 14,
        },
    },
    "MULTIMODE": {
        "road": {
            "base_rate": 1.35,
            "fuel_surcharge_pct": 0.18,
            "transit_min_days": 4,
            "transit_max_days": 10,
        },
        "rail": {
            "base_rate": 0.72,
            "fuel_surcharge_pct": 0.13,
            "transit_min_days": 8,
            "transit_max_days": 16,
        },
    },
    "PANAFRICA": {
        "road": {
            "base_rate": 1.50,
            "fuel_surcharge_pct": 0.20,
            "transit_min_days": 5,
            "transit_max_days": 12,
        },
        "air": {
            "base_rate": 6.20,
            "fuel_surcharge_pct": 0.40,
            "transit_min_days": 1,
            "transit_max_days": 2,
        },
    },
}

# ---------------------------------------------------------------------------
# Origins (African cities) and international destinations
# ---------------------------------------------------------------------------
ORIGINS: list[str] = [
    "Lagos", "Accra", "Abidjan", "Dakar",
    "Abuja", "Kano", "Douala", "Nairobi",
]

DESTINATIONS: list[str] = [
    "Rotterdam", "Hamburg", "Shanghai", "Singapore",
    "Mumbai", "Dubai", "New York", "Santos",
]

# ---------------------------------------------------------------------------
# Corridors — 8 Africa-to-world trade lanes with realistic great-circle distances
# ---------------------------------------------------------------------------
CORRIDORS: list[dict] = [
    {
        "corridor_id": "LOS-RTM",
        "origin": "Lagos",
        "destination": "Rotterdam",
        "distance_km": 9_200,
        "available_modes": ["sea", "air"],
    },
    {
        "corridor_id": "LOS-PVG",
        "origin": "Lagos",
        "destination": "Shanghai",
        "distance_km": 17_500,
        "available_modes": ["sea", "air"],
    },
    {
        "corridor_id": "NBO-DXB",
        "origin": "Nairobi",
        "destination": "Dubai",
        "distance_km": 3_000,
        "available_modes": ["air", "sea"],
    },
    {
        "corridor_id": "ACC-HAM",
        "origin": "Accra",
        "destination": "Hamburg",
        "distance_km": 8_800,
        "available_modes": ["sea", "air"],
    },
    {
        "corridor_id": "DKR-JFK",
        "origin": "Dakar",
        "destination": "New York",
        "distance_km": 6_900,
        "available_modes": ["sea", "air"],
    },
    {
        "corridor_id": "ABJ-SIN",
        "origin": "Abidjan",
        "destination": "Singapore",
        "distance_km": 12_500,
        "available_modes": ["sea", "air"],
    },
    {
        "corridor_id": "DLA-BOM",
        "origin": "Douala",
        "destination": "Mumbai",
        "distance_km": 8_500,
        "available_modes": ["sea", "air"],
    },
    {
        "corridor_id": "KAN-BSB",
        "origin": "Kano",
        "destination": "Santos",
        "distance_km": 7_800,
        "available_modes": ["air", "sea"],
    },
]

# ---------------------------------------------------------------------------
# Reference lookups
# ---------------------------------------------------------------------------
TRANSPORT_MODES: list[str] = ["road", "rail", "air", "sea"]

COST_COMPONENTS: list[str] = [
    "base_rate", "fuel_surcharge", "weight_premium", "customs_fee", "insurance",
]

# Which fuel type each mode consumes (used by fuel_price_generator / stream_processor)
FUEL_TYPE_BY_MODE: dict[str, str] = {
    "road": "diesel",
    "rail": "diesel",
    "air": "jet_fuel",
    "sea": "bunker_fuel",
}

# ---------------------------------------------------------------------------
# Cost-calculation helpers
# ---------------------------------------------------------------------------

def calculate_cost(
    carrier_id: str,
    mode: str,
    weight_kg: float,
    fuel_index: float = 1.0,
) -> dict:
    """
    Return a full cost breakdown for one shipment leg.

    weight_premium tiers:
      • >500 kg → 8 % of base
      • >200 kg → 4 % of base
      • ≤200 kg → 0
    customs_fee: 3 % of base
    insurance:   1 % of base
    """
    card = RATE_CARDS[carrier_id][mode]
    base = card["base_rate"] * weight_kg
    fuel_surcharge = base * card["fuel_surcharge_pct"] * fuel_index

    if weight_kg > 500:
        weight_premium = base * 0.08
    elif weight_kg > 200:
        weight_premium = base * 0.04
    else:
        weight_premium = 0.0

    customs_fee = base * 0.03
    insurance = base * 0.01
    total = base + fuel_surcharge + weight_premium + customs_fee + insurance

    return {
        "base_rate": round(base, 2),
        "fuel_surcharge": round(fuel_surcharge, 2),
        "weight_premium": round(weight_premium, 2),
        "customs_fee": round(customs_fee, 2),
        "insurance": round(insurance, 2),
        "total": round(total, 2),
    }


def get_carriers_for_mode(mode: str) -> list[str]:
    """Return carrier IDs that support the given transport mode."""
    return [cid for cid, c in CARRIERS.items() if mode in c["modes"]]


def get_cheapest_alternative(
    current_carrier_id: str,
    available_modes: list[str],
    weight_kg: float,
    fuel_index: float = 1.0,
) -> dict | None:
    """
    Find the cheapest alternative carrier/mode for the same corridor.
    Returns None when no alternative exists.
    """
    best: dict | None = None
    for mode in available_modes:
        for cid in get_carriers_for_mode(mode):
            if cid == current_carrier_id:
                continue
            cost = calculate_cost(cid, mode, weight_kg, fuel_index)
            if best is None or cost["total"] < best["total"]:
                best = {
                    "carrier_id": cid,
                    "carrier_name": CARRIERS[cid]["carrier_name"],
                    "mode": mode,
                    **cost,
                }
    return best
