#!/usr/bin/env python3
"""One-time public-source collector for the preregistered Scout field sample.

Install scripts/requirements-scout-field.txt in an isolated environment. This
script never imports Scout, calls a model, or reads model evaluation artifacts.
It records every accepted source's original publisher URL and redirect target.
"""
import argparse
import datetime as dt
import gzip
import hashlib
import json
import pathlib
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET

import requests
from googlenewsdecoder import gnewsdecoder
from lxml import html

ROOT = pathlib.Path(__file__).resolve().parents[1] / 'packages/scout/research/fieldCorpus'
USER_AGENT = 'ScoutFieldCorpus/1.0 (public-source evaluation; no model calls)'
EXTRACTION_VERSION = 'field-lxml-paragraph-v2'
MIN_DATE = dt.date(2023, 1, 1)
CITIES = ('Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack')

# Fixed named-source search slots after a public-title feasibility search on
# 2026-12-09, before any Scout/model run. "event_seeking" is NOT a label.
# A matching title is still reviewed independently and may be a negative.
SLOTS = (
    ('p01', 'event_seeking', 'DEA opens new laboratory facility in Londonderry NH', 'DEA opens new laboratory facility in Londonderry'),
    ('p02', 'event_seeking', 'Mark Stebbins Community Center Opens to the Public', 'Mark Stebbins Community Center Opens'),
    ('p03', 'event_seeking', 'Southern NH Medical Center Opens Nashua Departure Lounge', 'Southern NH Medical Center Opens Nashua Departure Lounge'),
    ('p04', 'event_seeking', 'Goffstown Gets New Aroma Joes On Mast Road', 'Goffstown Gets New Aroma Joe'),
    ('p05', 'event_seeking', 'Nashua QDOBA To Mark Grand Opening', 'Nashua QDOBA To Mark Grand Opening'),
    ('p06', 'event_seeking', 'Mesozoic Tiki Bar Opens On Nashua Main Street', 'Mesozoic Tiki Bar Opens'),
    ('p07', 'event_seeking', 'Heavnly Donuts Expanding To Manchester NH With Brand New Location', 'Donuts Expanding To Manchester'),
    ('p08', 'event_seeking', 'Best Italian Restaurant New Hampshire Opens Up 2nd Location Nashua', 'Opens Up 2nd Location in Nashua'),
    ('p09', 'event_seeking', 'Infinity Aviation Group opens remodeled FBO at Nashua New Hampshire', 'Infinity Aviation Group opens remodeled FBO'),
    ('p10', 'event_seeking', 'Afro Fusion Lounge and Restaurant opens in Manchester', 'Afro Fusion Lounge and Restaurant opens'),
    ('p11', 'event_seeking', 'New Hampshire’s Hottest New Restaurants', 'New Hampshire’s Hottest New Restaurants'),
    ('p12', 'event_seeking', 'Southern New Hampshire Health Opens First Retail Pharmacy Nashua', 'Health Opens First Retail Pharmacy'),
    ('n01', 'control_seeking', 'Velcro plans to move Manchester manufacturing to Somersworth', 'Velcro plans to move Manchester'),
    ('n02', 'control_seeking', 'Vicor Acquires New Hampshire Sites for Two Additional ChiP Fabs', 'Vicor Acquires New Hampshire Sites'),
    ('n03', 'control_seeking', 'Nongfu Spring drops plans for bottling company in Nashua', 'Nongfu Spring drops plans'),
    ('n04', 'control_seeking', 'Proposal ICE facility Merrimack will not move forward', 'Proposal for ICE facility in Merrimack'),
    ('n05', 'control_seeking', 'AAM15 Management acquires DoubleTree in Manchester NH', 'AAM15 Management acquires DoubleTree'),
    ('n06', 'control_seeking', 'VCA Animal Hospital Bedford sells Marcus Millichap', 'VCA Animal Hospital in Bedford'),
    ('n07', 'control_seeking', 'Circuit Board Assembler Doubles Operations Move Londonderry', 'Circuit Board Assembler Doubles Operations'),
    ('n08', 'control_seeking', 'New Hampshire Crew Tackles Complex Renovation Historic Building', 'New Hampshire Crew Tackles Complex Renovation'),
    ('n09', 'control_seeking', 'Aramark narrow recommendation Manchester schools contract reset', 'Aramark gets narrow recommendation'),
    ('n10', 'control_seeking', 'Advocates challenge EPA approval Manchester wastewater permit', 'Advocates challenge EPA approval of Manchester'),
    ('n11', 'control_seeking', 'Anheuser-Busch shutter Merrimack facility', 'Anheuser-Busch to shutter its Merrimack'),
    ('n12', 'control_seeking', 'Nashua Elm Street Middle School redevelopment recommendation', 'Nashua aims to have project recommendation'),
)

def extract(raw):
    doc = html.fromstring(raw)
    for node in doc.xpath('//script|//style|//noscript|//nav|//footer|//header|//form|//aside'):
        node.drop_tree()
    articles = doc.xpath('//article')
    mains = doc.xpath('//main')
    root = max(articles, key=lambda x: len(x.text_content())) if articles else (
        max(mains, key=lambda x: len(x.text_content())) if mains else doc)
    lines = []
    for node in root.xpath('.//h1|.//h2|.//h3|.//p|.//li'):
        line = re.sub(r'\s+', ' ', node.text_content()).strip()
        if line and (not lines or line != lines[-1]): lines.append(line)
    result = '\n'.join(lines)
    if len(result) < 500:
        result = re.sub(r'(?<=[.!?])\s+(?=[A-Z])', '\n', re.sub(r'\s+', ' ', root.text_content()).strip())
    return result

def bounded_text(raw):
    text = extract(raw)
    return text[:12000].rsplit(' ', 1)[0] if len(text) > 12000 else text

def reextract(output):
    manifest_file = output / 'manifest.json'
    manifest = json.loads(manifest_file.read_text())
    for source in manifest['sources']:
        raw = gzip.decompress((output / source['rawSnapshot']).read_bytes())
        if hashlib.sha256(raw).hexdigest() != source['rawSha256']:
            raise RuntimeError(f'raw source changed: {source["id"]}')
        text = bounded_text(raw)
        if len(text) < 500: raise RuntimeError(f'extraction too short: {source["id"]}')
        data = (text + '\n').encode('utf-8')
        (output / source['extractedText']).write_bytes(data)
        source['textSha256'] = hashlib.sha256(data).hexdigest()
        source['textCharacters'] = len(text)
        source['extractionVersion'] = EXTRACTION_VERSION
    manifest['extractionRevisedAt'] = dt.datetime.now(dt.timezone.utc).isoformat()
    manifest['extractionRevisionReason'] = 'preserve source paragraph boundaries for citation and human review; raw snapshots unchanged'
    manifest_file.write_text(json.dumps(manifest, indent=2) + '\n')
    return len(manifest['sources'])

def rss(query):
    url = 'https://news.google.com/rss/search?' + urllib.parse.urlencode(
        {'q': query, 'hl': 'en-US', 'gl': 'US', 'ceid': 'US:en'})
    for pause in (0, 10, 30, 60):
        if pause: time.sleep(pause)
        response = requests.get(url, headers={'User-Agent': USER_AGENT}, timeout=20)
        if response.status_code != 429: break
    response.raise_for_status()
    return url, ET.fromstring(response.content).find('channel').findall('item')

def collect(output, max_rank=20, resume=False):
    output.mkdir(parents=True, exist_ok=True)
    if (output / 'manifest.json').exists() and not resume:
        raise RuntimeError('corpus_already_collected: use --resume only for unfilled slots')
    started = dt.datetime.now(dt.timezone.utc).isoformat()
    seen = set()
    entries = []
    attempts = []
    if resume and (output / 'manifest.json').exists():
        previous = json.loads((output / 'manifest.json').read_text())
        started = previous['selectionStartedAt']
        entries = previous['sources']
        attempts = previous['selectionAttempts']
        seen = {row['originalUrl'] for row in entries}
        if len(entries) == len(SLOTS):
            print('corpus already complete; preserving manifest and snapshots', flush=True)
            return len(entries)
    for slot, stratum, query, title_needle in SLOTS:
        if any(row['id'] == slot for row in entries): continue
        try: feed_url, items = rss(query)
        except requests.RequestException:
            attempts.append({'slot': slot, 'reason': 'feed_unavailable_after_bounded_retry'})
            print(slot, 'UNFILLED: feed unavailable', flush=True)
            continue
        selected = None
        for rank, item in enumerate(items[:max_rank], 1):
            title = item.findtext('title') or ''
            normalize_title = lambda value: re.sub(r'[^a-z0-9]+', ' ', value.lower()).strip()
            if normalize_title(title_needle) not in normalize_title(title):
                attempts.append({'slot': slot, 'rank': rank, 'reason': 'preregistered_title_mismatch'}); continue
            pub_raw = item.findtext('pubDate') or ''
            try:
                published = dt.datetime.strptime(pub_raw, '%a, %d %b %Y %H:%M:%S %Z').date()
            except ValueError:
                attempts.append({'slot': slot, 'rank': rank, 'reason': 'unparseable_publication_date'}); continue
            if published < MIN_DATE or published > dt.datetime.now(dt.timezone.utc).date():
                attempts.append({'slot': slot, 'rank': rank, 'reason': 'outside_date_window'}); continue
            result = gnewsdecoder(item.findtext('link') or '')
            original_url = result.get('decoded_url') if result.get('success') else None
            if not original_url or not original_url.startswith('https://') or original_url in seen:
                attempts.append({'slot': slot, 'rank': rank, 'reason': 'decode_or_duplicate'}); continue
            try:
                response = requests.get(original_url, headers={'User-Agent': USER_AGENT}, timeout=25,
                                        allow_redirects=True)
                body = response.content
                text = bounded_text(body) if response.status_code == 200 and 'html' in response.headers.get('content-type', '') else ''
            except (requests.RequestException, ValueError, UnicodeError):
                attempts.append({'slot': slot, 'rank': rank, 'reason': 'retrieval_failed'}); continue
            if response.status_code != 200 or len(text) < 500:
                attempts.append({'slot': slot, 'rank': rank, 'reason': 'http_or_extraction_insufficient', 'status': response.status_code}); continue
            if not any(re.search(r'\b' + city + r'\b', text[:3000], re.I) for city in CITIES):
                attempts.append({'slot': slot, 'rank': rank, 'reason': 'outside_authorized_city_text'}); continue
            stamp = dt.datetime.now(dt.timezone.utc).isoformat()
            raw_path = output / f'{slot}.html.gz'
            with raw_path.open('wb') as fh:
                with gzip.GzipFile(filename='', mode='wb', fileobj=fh, mtime=0) as gz: gz.write(body)
            text_path = output / f'{slot}.txt'
            text_path.write_text(text + '\n', encoding='utf-8')
            selected = {'id': slot, 'samplingStratum': stratum, 'query': query,
                        'titleNeedle': title_needle,
                        'feedUrl': feed_url, 'feedRank': rank, 'feedTitle': title,
                        'feedPublishedAt': pub_raw, 'originalUrl': original_url,
                        'finalUrl': response.url, 'retrievedAt': stamp,
                        'httpStatus': response.status_code, 'contentType': response.headers.get('content-type'),
                        'extractionVersion': EXTRACTION_VERSION, 'rawSnapshot': raw_path.name,
                        'rawSha256': hashlib.sha256(body).hexdigest(), 'rawBytes': len(body),
                        'extractedText': text_path.name,
                        'textSha256': hashlib.sha256((text + '\n').encode()).hexdigest(),
                        'textCharacters': len(text)}
            seen.add(original_url)
            break
        if selected: entries.append(selected)
        else: attempts.append({'slot': slot, 'reason': 'no_eligible_page_in_rank_window'})
        print(slot, selected['feedTitle'][:90] if selected else 'UNFILLED', flush=True)
        time.sleep(5)
    manifest = {'spec': 'SPEC-SCOUT-P0-FIELD-VALIDATION-001', 'selectionRuleVersion': 'news-rss-preregistered-titles-v6',
                'ruleRevisions': ['v2 initial 24 named titles; eight slots unfilled',
                                  'v3 replacement titles filled five slots; remaining three source dates predated 2023',
                                  'v4 replacement titles for three remaining slots, before model evaluation',
                                  'v5 replaced p11 after source audit showed the Whole Foods opening was in Salem outside mission geography',
                                  'v6 p11 publisher retrieval failed; replacement is a genuine 2026 multi-location restaurant source with in-scope facilities; no model output consulted'],
                'selectionStartedAt': started, 'selectionEndedAt': dt.datetime.now(dt.timezone.utc).isoformat(),
                'collectionWindow': {'publishedFrom': MIN_DATE.isoformat(), 'publishedThrough': 'collection day',
                                     'rankLimitPerSlot': max_rank}, 'cityScope': list(CITIES),
                'sources': entries, 'selectionAttempts': attempts}
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return len(entries)

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--out', type=pathlib.Path, default=ROOT / 'sources')
    parser.add_argument('--resume', action='store_true')
    parser.add_argument('--reextract-from-snapshots', action='store_true')
    args = parser.parse_args()
    count = reextract(args.out) if args.reextract_from_snapshots else collect(args.out, resume=args.resume)
    print(f'collected {count}/{len(SLOTS)} pages')
    raise SystemExit(0 if count == len(SLOTS) else 3)
