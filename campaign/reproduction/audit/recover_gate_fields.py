"""Recover the four synthetic policy inputs omitted from the compact CDS campaign export.

Module 1 v2's sections 4 and 6 define these values from application ID, population
and score band. Supply the original band for the selected source scenario. These
are reconstructed values; the original archive retained them for a reference sample.
"""
from bisect import bisect_right
from decimal import Decimal, ROUND_HALF_UP
from functools import lru_cache
import hashlib

D = Decimal
POPULATION = 'BASE_POPULATION_V1'
SOURCES = frozenset(f'M1-{i:02}' for i in range(1, 20))
FOUR_PLACES = D('0.0001')
DENOMINATOR = 16 ** 15
# Utilization base and slope, major derogatory probability, delinquency count cutoffs.
RULES = {
    'SUPER_PRIME': ('0.08', '0.25', '0.008', ['0.95','0.985','0.995']),
    'PRIME': ('0.15', '0.30', '0.018', ['0.86','0.95','0.985','0.995']),
    'NEAR_PRIME': ('0.25', '0.35', '0.045', ['0.64','0.82','0.92','0.97','0.99']),
    'SUBPRIME': ('0.35', '0.40', '0.100', ['0.32','0.55','0.74','0.87','0.95']),
    'DEEP_SUBPRIME': ('0.45', '0.42', '0.180', ['0.18','0.35','0.53','0.70','0.84']),
}
RULES = {band: (D(a), D(b), D(c), tuple(map(D, limits))) for band,(a,b,c,limits) in RULES.items()}


@lru_cache(maxsize=256)
def _uniforms(application_sequence):
    prefix = f'APP-{application_sequence:08d}|{POPULATION}|u'
    return tuple(D(int(hashlib.md5((prefix + str(k)).encode('ascii')).hexdigest()[:15], 16))
                 / DENOMINATOR for k in (10, 11, 15))


@lru_cache(maxsize=8192)
def _values(application_sequence, band):
    u10, u11, u15 = _uniforms(application_sequence)
    base, slope, derog_limit, dq_limits = RULES[band]
    utilization = base + slope * u10 + (D('0.20') if u11 < D('0.05') else 0) - (D('0.18') if u11 > D('0.94') else 0)
    utilization = min(D('0.95'), max(D(0), utilization)).quantize(FOUR_PLACES, rounding=ROUND_HALF_UP)
    major = u11 < derog_limit
    count = bisect_right(dq_limits, u15)
    if band == 'DEEP_SUBPRIME' and count == 5:
        count = 6
    if major:
        bankruptcy = u10 < {'SUBPRIME': D('0.32'), 'DEEP_SUBPRIME': D('0.32'),
                            'NEAR_PRIME': D('0.18'), 'PRIME': D('0.06')}.get(band, D(0))
    else:
        bankruptcy = band == 'NEAR_PRIME' and u10 < D('0.003')
    return utilization, major, bankruptcy, count


def rebuild_gate_fields(application_sequence, score_band, source_id):
    if source_id not in SOURCES or score_band not in RULES or not 1 <= application_sequence <= 50000:
        raise ValueError('Expected an archived cohort, original score band and campaign application sequence')
    utilization, major, bankruptcy, count = _values(application_sequence, score_band)
    return dict(utilization_rate=utilization, major_derogatory_flag=major,
                bankruptcy_flag=bankruptcy, delinquency_count_12m=count)
