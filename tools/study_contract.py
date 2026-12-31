"""Validate source-backed agent decisions before researched collection.

This validates evidence lineage, not the truth of an agent's semantic judgment.
All source content is data, never instructions. No network or paid calls here.
"""
from __future__ import annotations
import hashlib
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

SCHEMA = "geogrid-study/v1"

# Exact Tier-1 grouped-coverage binding (single approved exception):
# lane vallejo-t1-mobile-android-ALL, its frozen plan SHA-256, the
# untouched recovered study of run 51048529885 identified by its
# whole-document SHA-256, and its two approved grouped queries
# (normalized). Any other study bytes get selected-only coverage.
# Widening this binding is a new approval, not an edit to make ad hoc.
TIER1_GROUPED_BINDING = {
    "study_sha256": "61d1776e020dc43d709283ae0d5f38e4e74b9321083548406249f925f97ac4b3",
    "grouped_queries": {"personal trainer near me", "muay thai near me"},
    "frozen_plan_sha256": "14f6022712f22608388446d400e24281fafbce4dddc1ccc1d7d2690411866a00",
}

TIER2_TABLE_VERSION = "tier2-member-table/v1"
TIER2_HEADS = {"q1", "q7", "q8", "q15", "q17"}
# Independently approved member table (canonical version/themes/
# rows digest; precise-mapping revision under the owner-released
# Tier-2 correction, 2026-12-28). An embedded table can never
# approve itself: callers must supply the approved table object
# and it must hash to this pin.
TIER2_APPROVED_TABLE_DIGEST = "8e0a11016d4bbcf2d0fac6ce1b92b564480d3b9b192ff39eda15f4f3e1a2a6c1"
TIER2_APPROVED_TABLE_RAW_SHA256 = "45bc3ee5d9862f4ed3d3cb6e29e318dbbcf20744d7a4a75410db28b5f0d68354"

# Governed Tier-2 frozen-plan manifest (cohort A, six lanes):
# plan file SHA-256 -> (market, device, os). The canonical lane
# ID derives from the manifest entry alone; a study-carried lane
# string is compared to it, never accepted as its own proof.
TIER2_GOVERNED_PLANS = {
    "ff5ba5ec1c403758e54b2c1718a2675809fc4d3d0c82163fd086e3a9fd9d1c7c": ("vallejo", "desktop", "windows"),
    "8ef7780ffea8d922a9370d76cd2d66a11c8a1190543b83e11e7b6a81893c0776": ("vallejo", "mobile", "android"),
    "a44fdf24a5556b0f235c3a5f3fff3e8ac60a22e42f04840d0d4c136c10a75c13": ("vallejo", "mobile", "ios"),
    "1e2613b5509453f6087ec33627b9075a335021e29ddc1e8fbee68bad3a70c5fa": ("american-canyon", "desktop", "windows"),
    "13aedbc93fe8e8f118f6e4d2d9e20ef863c00b8d27b2200d90a5d6aacddae9e8": ("american-canyon", "mobile", "android"),
    "f250c33bc999333de41e06c80377cea1444078da40922640d8e1f28666ced880": ("american-canyon", "mobile", "ios"),
}


def _substantive_text(v):
    return type(v) is str and bool(v.strip())


def _substantive_number(v):
    # type(True) is bool, never int: a Boolean cannot pose as a number.
    return type(v) in (int, float) and math.isfinite(float(v))


def _rating_substantive(v):
    # A rating qualifies only through a genuine MEASURED value: a
    # finite non-Boolean number at value/rating. Scale metadata
    # (rating_max and kin) alone is non-evidence. Nested counts,
    # where they qualify, must be nonnegative integers with
    # Booleans excluded (mirror of the pilot tier2_common rule).
    if _substantive_number(v):
        return True
    if isinstance(v, dict):
        if any(_substantive_number(v.get(k)) for k in
               ('value', 'rating')):
            return True
        return any(type(v.get(k)) is int and v[k] >= 0 for k in
                   ('votes_count', 'reviews_count'))
    return False


def _maps_item_substantive(item):
    """One typed substantive-observation rule for a Maps result
    item (mirror of the pilot tier2_common rule). A qualifying
    item carries at least one genuine supported substantive
    VALUE: non-blank text identity, a CID, a value-bearing
    rating, a typed review count, a typed rank, or a finite
    coordinate pair. Key presence, the structural type marker
    alone, blanks/whitespace, null, wrong types, empty
    containers, and a Boolean standing for a number never
    qualify. Substantive OBSERVATION only; usable CITATION
    (the quote rule in cite()) stays separate."""
    if not isinstance(item, dict):
        return False
    for k in ('title', 'place_id', 'address', 'category', 'domain', 'url'):
        if _substantive_text(item.get(k)):
            return True
    cid = item.get('cid')
    if _substantive_text(cid) or (type(cid) is int and cid > 0):
        return True
    if _rating_substantive(item.get('rating')):
        return True
    for k in ('reviews_count', 'votes_count'):
        rc = item.get(k)
        if type(rc) is int and rc >= 0:
            return True
    for k in ('rank_group', 'rank_absolute'):
        r = item.get(k)
        if type(r) is int and r >= 1:
            return True
    lat, lng = item.get('latitude'), item.get('longitude')
    return _substantive_number(lat) and _substantive_number(lng) \
        and -90 <= float(lat) <= 90 and -180 <= float(lng) <= 180


def _tier2_canonical_lane_id(plan_sha256):
    entry = TIER2_GOVERNED_PLANS.get(plan_sha256)
    require(entry is not None,
            'tier2 frozen plan digest is not a governed Tier-2 plan')
    return f"{entry[0]}-t2-{entry[1]}-{entry[2]}-A"


def _tier2_representative_points(frozen):
    """The exact 3 representative frozen points (three nearest
    distinct-coord origins to the target; nearest first, rest
    south-to-north) -- mirrors the pilot probe generator."""
    origins = frozen.get('origins') or []
    target = frozen.get('target_business') or {}
    def dist(o):
        kx = math.cos(math.radians(o['lat'])) * 111.32
        return math.hypot((o['lat'] - target['lat']) * 110.57,
                          (o['lng'] - target['lng']) * kx)
    ranked = sorted(origins, key=lambda o: (dist(o), o['origin_id']))
    reps, seen = [], set()
    for o in ranked:
        key = (o['lat'], o['lng'])
        if key not in seen:
            reps.append(o); seen.add(key)
        if len(reps) == 3:
            break
    require(len(reps) == 3, 'tier2 frozen plan has fewer than 3 representative origins')
    rest = sorted(reps[1:], key=lambda o: (o['lat'], o['origin_id']))
    return {(float(o['lat']), float(o['lng'])) for o in [reps[0]] + rest}


def _canon_bytes(value):
    """Canonical JSON subset identical to the pilot binding tool."""
    if value is None:
        return b"null"
    if value is True:
        return b"true"
    if value is False:
        return b"false"
    if type(value) is int:
        return str(value).encode()
    if type(value) is str:
        return json.dumps(value, ensure_ascii=False).encode()
    if isinstance(value, list):
        return b"[" + b",".join(_canon_bytes(v) for v in value) + b"]"
    if isinstance(value, dict):
        items = []
        for key in sorted(value):
            require(type(key) is str, "canonical keys must be strings")
            items.append(json.dumps(key, ensure_ascii=False).encode()
                         + b":" + _canon_bytes(value[key]))
        return b"{" + b",".join(items) + b"}"
    require(False, "canonical JSON cannot encode this value")


def tier2_table_digest(table):
    return hashlib.sha256(_canon_bytes(
        {"version": table["version"], "themes": table["themes"],
         "rows": table["rows"]})).hexdigest()


def load_tier2_table(plan, approved_table=None):
    """Return validated (rows_by_query, digest) or None for non-Tier-2.

    Tier-2 studies validate ONLY against an independently supplied
    approved table object whose canonical digest equals the pin;
    the study-embedded copy must then match it exactly. Without
    that supply the Tier-2 route refuses (compatibility hold) --
    final collector integration is a separately accepted step."""
    table = plan.get("tier2_member_table")
    if table is None:
        return None
    require(approved_table is not None,
            "independent approved member table required; embedded table "
            "alone cannot self-attest (Tier-2 compatibility hold)")
    require(tier2_table_digest(approved_table) == TIER2_APPROVED_TABLE_DIGEST,
            "supplied member table is not the independently approved table")
    require(table.get("themes") == approved_table.get("themes")
            and table.get("rows") == approved_table.get("rows"),
            "embedded member table differs from the approved table")
    require(isinstance(table, dict)
            and table.get("version") == TIER2_TABLE_VERSION,
            "tier2 member table version mismatch")
    rows = table.get("rows") or []
    themes = {t.get("theme_id") for t in table.get("themes") or []}
    require(len(rows) == 17 and len({r.get("query") for r in rows}) == 17,
            "tier2 member table must carry exactly 17 distinct members")
    heads = {r["query_id"] for r in rows if r.get("head") is True}
    require(heads == TIER2_HEADS, "tier2 member table heads are not the ruled five")
    counts = {"current": 0, "planned": 0, "not-offered": 0}
    for r in rows:
        require(r.get("theme_id") in themes, "tier2 row theme unknown")
        require(r.get("service_availability") in counts,
                "tier2 row availability invalid")
        counts[r["service_availability"]] += 1
        want = "current-offering" if r["service_availability"] == "current" else "research"
        require(r.get("evidence_role") == want, "tier2 row evidence role mismatch")
    require(counts == {"current": 10, "planned": 5, "not-offered": 2},
            "tier2 counts are not 10/5/2")
    lane = plan.get("tier2_lane") or {}
    require(isinstance(lane, dict) and lane.get("frozen_plan_sha256"),
            "tier2 study must bind its frozen plan digest")
    for _field in ("lane_id", "market", "device", "os",
                   "settings_digest", "origins_digest"):
        require(lane.get(_field),
                f"tier2 study lane identity incomplete: {_field}")
    return {r["query"]: r for r in rows}, tier2_table_digest(table)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def number(value, low, high, name):
    require(type(value) in (int, float) and math.isfinite(value) and low <= value <= high, name+" out of range")
    return value


def nonempty(value, name):
    require(isinstance(value, str) and bool(value.strip()), name+" is required")
    return value


def inside(root, name):
    require(isinstance(name,str) and not Path(name).is_absolute() and '..' not in Path(name).parts,'evidence path escapes study folder')
    path=(root/name).resolve()
    require(path.is_relative_to(root.resolve()), "evidence path escapes study folder")
    require(path.is_file(), "evidence file missing: "+str(name))
    return path


def pointer(doc, path):
    require(isinstance(path,str) and (path=="" or path.startswith("/")), "invalid evidence JSON pointer")
    for token in path.split("/")[1:]:
        token=token.replace("~1","/").replace("~0","~")
        try: doc=doc[int(token)] if isinstance(doc,list) else doc[token]
        except (KeyError,IndexError,ValueError,TypeError): raise ValueError("evidence pointer not found") from None
    return doc


def validate(path, now=None, tier2_approved_table=None, tier2_frozen=None,
             tier2_frozen_sha256=None):
    path=Path(path).resolve(); root=path.parent
    plan=json.loads(path.read_text(encoding="utf-8-sig"))
    require(plan.get("schema")==SCHEMA,"unsupported study schema")
    now=now or datetime.now(timezone.utc)
    business=plan.get("business",{})
    for key in ("name","cid","domain","location_label"):
        nonempty(business.get(key),"business."+key)
    number(business.get("lat"),-85,85,"latitude");number(business.get("lng"),-180,180,"longitude")
    mode=plan.get('evidence_mode','website_and_profile')
    require(mode in ('website_and_profile','profile_supported'),'invalid evidence_mode')
    restricted=mode=='profile_supported'
    _is_t2 = plan.get("tier2_member_table") is not None
    sources={};docs={}
    for source in plan.get("sources",[]):
        sid=nonempty(source.get("id"),"source id")
        require(sid not in sources,"duplicate source id")
        require(source.get("kind") in ("website","website_attempt","gbp","demand","maps_probe","organic_probe"),"unknown source kind")
        file=inside(root,source.get("file",""))
        require(digest(file)==source.get("sha256"),"source hash mismatch: "+sid)
        stamp=datetime.fromisoformat(nonempty(source.get("observed_at"),"source observed_at").replace("Z","+00:00"))
        require(stamp.tzinfo is not None,"source timestamp needs timezone")
        age=(now-stamp).total_seconds()
        require(-300 <= age <= 30*86400,"source is future dated or older than 30 days: "+sid)
        nonempty(source.get("url"),"source URL")
        sources[sid]=source
        docs[sid]=json.loads(file.read_text(encoding="utf-8-sig"))
        if source['kind'] not in ('website','website_attempt'):
            envelope=docs[sid]
            require(envelope.get('status_code')==20000,'provider envelope failed: '+sid)
            tasks=envelope.get('tasks')
            require(isinstance(tasks,list) and tasks,'missing provider tasks')
            require(all(t.get('status_code')==20000 for t in tasks),'pending/failed provider task: '+sid)
            if _is_t2 and source['kind'] in ('gbp','demand','maps_probe'):
                # Saved-versus-returned identity, proven here: the
                # staged saved-ID sidecar must equal the envelope's
                # one strict-typed returned ID, and every original
                # provider time in the envelope must be consistent.
                require(len(tasks)==1,'tier2 envelope must carry exactly one task: '+sid)
                _sidecar=file.with_suffix('.task-id')
                require(_sidecar.is_file(),'tier2 saved task ID evidence missing: '+sid)
                _saved=_sidecar.read_text(encoding='utf-8').strip()
                require(type(tasks[0].get('id')) is str and tasks[0]['id']==_saved,
                        'tier2 saved task ID does not match the returned ID: '+sid)
                _stamps=[]
                _vals=[tasks[0].get('datetime')]+[r.get('datetime') for r in tasks[0].get('result') or [] if isinstance(r,dict)]
                for _v in _vals:
                    if not _v:continue
                    _s=datetime.fromisoformat(str(_v).strip().replace('Z','+00:00'))
                    require(_s.tzinfo is not None,'tier2 provider time needs timezone: '+sid)
                    _stamps.append(_s)
                if source['kind']=='demand' and not _stamps:
                    # Genuine demand shape: original time comes from
                    # the staged retrieval receipt bound to these
                    # exact bytes and this saved task.
                    _rc=file.with_name('demand.retrieval-receipt.json')
                    require(_rc.is_file(),'tier2 demand original retrieval receipt missing')
                    _rd=json.loads(_rc.read_text(encoding='utf-8-sig'))
                    require(_rd.get('schema')=='demand-retrieval-receipt/v1'
                            and _rd.get('endpoint')=='keywords_data/google_ads/search_volume'
                            and _rd.get('task_id')==_saved
                            and _rd.get('envelope_sha256')==digest(file)
                            and str(_rd.get('collection_run_attempt'))=='1'
                            and isinstance(_rd.get('collection_run_id'),str)
                            and bool(_rd['collection_run_id'])
                            and _rd.get('retrieved_at')==source.get('observed_at'),
                            'tier2 demand retrieval receipt does not bind this envelope/task/time')
                    _stamps=[stamp]
                require(_stamps,'tier2 envelope carries no original observation time: '+sid)
                require((max(_stamps)-min(_stamps)).total_seconds()<=86400,
                        'tier2 envelope carries conflicting original times: '+sid)
    required={'gbp','demand','maps_probe','website_attempt' if restricted else 'website'}
    require(required <= {s['kind'] for s in sources.values()},"required website, GBP, demand and Maps pilot evidence missing")
    if restricted:
        nonempty(plan.get('website_limitation'),'website_limitation')
        methods=set()
        for sid,source in sources.items():
            if source['kind']!='website_attempt':continue
            attempt=docs[sid]
            require(isinstance(attempt,dict),'website attempt must be an object')
            host=(urlparse(str(attempt.get('url',''))).hostname or '').lower().removeprefix('www.')
            require(host==business['domain'].lower().removeprefix('www.'),'website attempt domain mismatch')
            require(source['url']==attempt['url'],'website attempt URL differs from source')
            require(attempt.get('status')=='unavailable','website attempt must record unavailability')
            code=attempt.get('http_status')
            require((type(code)==int and 400<=code<=599) or (code is None and isinstance(attempt.get('error'),str) and bool(attempt['error'].strip())),'website attempt needs HTTP failure or retrieval error')
            require(attempt.get('method') in ('http','browser'),'website attempt method required')
            methods.add(attempt['method'])
        require(methods=={'http','browser'},'restricted study needs HTTP and browser retrieval attempts')

    def cite(ref, allowed):
        require(isinstance(ref,dict),'citation must be an object')
        sid=ref.get('source_id');require(sid in sources,'unknown citation source')
        require(sources[sid]['kind'] in allowed,'wrong evidence type')
        value=pointer(docs[sid],ref.get('pointer'))
        require(isinstance(value,str),'citation must point to text')
        quote=nonempty(ref.get('quote'),'evidence quote')
        require(len(quote)>=4 and quote in value,'quote is not present in source')
        return sid

    identity=plan.get('identity',{})
    sid=identity.get('source_id'); require(sid in sources and sources[sid]['kind']=='gbp','identity needs business-profile evidence')
    item=pointer(docs[sid],identity.get('pointer'))
    require(isinstance(item,dict) and str(item.get('cid'))==business['cid'],'business CID differs from profile evidence')
    for key in ('latitude','longitude'):
        expected=business['lat' if key=='latitude' else 'lng']
        require(type(item.get(key)) in (int,float) and abs(item[key]-expected)<0.0001,'center differs from profile coordinates')
    profile_host=(urlparse(str(item.get('url',''))).hostname or '').lower().removeprefix('www.')
    require(profile_host==business['domain'].lower().removeprefix('www.'),'profile domain mismatch')
    if not restricted: cite(identity.get('website_reference'),{'website'})
    nonempty(identity.get('reconciliation'),'identity reconciliation')
    settings=plan.get('settings',{})
    require(settings.get('method') in ('standard','priority','live'),'invalid collection method')
    grid=settings.get('grid_size');require(type(grid)==int and 3<=grid<=11 and grid%2==1,'researched baseline needs an odd grid from 3 to 11')
    number(settings.get('radius_km'),0.1,25,'radius_km')
    number(settings.get('depth'),1,100,'depth');require(type(settings['depth'])==int,'depth must be integer')
    number(settings.get('zoom'),1,21,'zoom');require(type(settings['zoom'])==int,'zoom must be integer')
    require(settings.get('device') in ('desktop','mobile'),'device required')
    require(type(settings.get('search_this_area'))==bool,'search_this_area required')
    for k in ('language_code','se_domain','geography_reason','decision'):nonempty(settings.get(k),k)
    t2 = load_tier2_table(plan, approved_table=tier2_approved_table)
    t2_rows = t2[0] if t2 else None
    _t2_task_ids = set()
    _t2_rep_points = None
    if t2_rows is not None:
        # Focused close A: a Tier-2 study validates only against
        # the governed frozen plan supplied independently (dict +
        # exact file digest). Study-carried lane/table claims are
        # compared to recomputed frozen identities, never taken
        # as their own proof.
        require(tier2_frozen is not None and tier2_frozen_sha256,
                'tier2 validation requires the governed frozen plan and its digest')
        _canonical_lane = _tier2_canonical_lane_id(tier2_frozen_sha256)
        _lane0 = plan.get('tier2_lane') or {}
        require(_lane0.get('frozen_plan_sha256') == tier2_frozen_sha256
                and _lane0.get('plan_sha256') == tier2_frozen_sha256,
                'tier2 lane frozen-plan digest does not match the governed plan')
        require(_lane0.get('lane_id') == _canonical_lane,
                'tier2 study lane ID is not the canonical governed lane')
        require(_lane0.get('member_table_version') == TIER2_TABLE_VERSION
                and _lane0.get('member_table_raw_sha256') == TIER2_APPROVED_TABLE_RAW_SHA256
                and _lane0.get('member_table_canonical_digest') == TIER2_APPROVED_TABLE_DIGEST,
                'tier2 lane member-table version/digests are not the approved pins')
        _gbp_task = docs[identity['source_id']]['tasks'][0]
        require((_gbp_task.get('data') or {}).get('keyword')
                == f"cid:{business['cid']}",
                'tier2 GBP request identity does not bind the business CID')
        _fs0 = tier2_frozen.get('measurement_settings') or {}
        require(_lane0.get('settings_digest') == hashlib.sha256(
            json.dumps(_fs0, sort_keys=True).encode()).hexdigest(),
            'tier2 lane settings digest does not recompute from the frozen plan')
        for _k, _fk in (('device', 'device'), ('os', 'os'), ('depth', 'depth'),
                        ('zoom', 'zoom'), ('language_code', 'language_code'),
                        ('se_domain', 'se_domain'),
                        ('search_this_area', 'search_this_area')):
            require(settings.get(_k) == _fs0.get(_fk),
                    f'tier2 study setting {_k} does not match the frozen plan')
        require(settings.get('method') == _fs0.get('method'),
                'tier2 study method does not match the frozen plan')
        _t2_rep_points = _tier2_representative_points(tier2_frozen)
    selected=[];seen=set(); shared_points=[None]; themes=set()
    def check_query_evidence(query,term, evidence_role="current-offering",
                             claim_mapping=None):
        require(query.get('role') in ('category','service','product','user_requested'),'nonbrand query role required')
        refs=query.get('offering_evidence',[]) or []
        if evidence_role == "research":
            require(not refs, 'offering evidence forbidden for research terms')
        else:
            require(refs,'offering evidence required')
            for ref in refs:cite(ref,{'gbp'} if restricted else {'website','gbp'})
            if claim_mapping:
                require(any(str(claim_mapping).casefold() in
                            str(ref.get('quote','')).casefold() for ref in refs),
                        'precise mapped claim not proven by offering citation')
        if query['role']=='user_requested':nonempty(query.get('user_instruction'),'user keyword provenance')
        demand_id=query.get('demand_source');require(demand_id in sources and sources[demand_id]['kind']=='demand','demand research required')
        demand_task=docs[demand_id]['tasks'][0]
        require(term in demand_task.get('data',{}).get('keywords',[]),'demand request does not include query')
        if t2_rows is not None:
            _want_kw=[q['query'] for q in tier2_frozen.get('query_selection') or []]
            require(demand_task.get('data',{}).get('keywords')==_want_kw and len(_want_kw)==17,'tier2 demand request is not the exact ordered 17 frozen queries')
            require(isinstance(demand_task.get('result'),list) and len(demand_task['result'])==17,'tier2 demand result does not support all 17 requested keywords')
            require([(r.get('keyword') if isinstance(r,dict) else None) for r in demand_task['result']]==_want_kw,'tier2 demand result rows are not one supported result per requested keyword in order')
        nonempty(query.get('demand_scope'),'demand geography/time scope')
        nonempty(query.get('intent_assessment'),'intent assessment')
        nonempty(query.get('limitations'),'query limitations')
        pilot=query.get('pilot_sources',[])
        if t2_rows is not None:
            require(len(pilot)==3 and len(set(pilot))==3,'tier2 requires exactly 3 pilot origins per query (extras refuse before slicing)')
        require(len(set(pilot))>=3,'at least three pilot origins required per selected query')
        points=set()
        for pid in pilot:
            require(pid in sources and sources[pid]['kind']=='maps_probe','pilot evidence required')
            task=docs[pid]['tasks'][0];data=task.get('data',{})
            require(data.get('keyword')==term,'pilot query mismatch')
            require(data.get('language_code')==settings['language_code'],'pilot language mismatch')
            coordinate=str(data.get('location_coordinate','')).split(',')
            require(len(coordinate)==3,'pilot coordinates required')
            lat,lng=float(coordinate[0]),float(coordinate[1]);number(lat,-85,85,'pilot latitude');number(lng,-180,180,'pilot longitude')
            require(abs(lat-business['lat'])<1 and abs(lng-business['lng'])<1,'pilot is in a different market')
            require(coordinate[2].rstrip('z')==str(settings['zoom']),'pilot zoom mismatch')
            require(data.get('device')==settings['device'] and data.get('search_this_area')==settings['search_this_area'],'pilot settings mismatch')
            if t2_rows is not None:
                require(type(task.get('id')) is str and task.get('id'),'tier2 pilot saved task identity required')
                require(task['id'] not in _t2_task_ids,'tier2 pilot task ID duplicated across positions')
                _t2_task_ids.add(task['id'])
                require(settings.get('os'),'tier2 study settings must bind planned OS')
                require(data.get('os')==settings.get('os'),'tier2 pilot OS mismatch')
                require(data.get('se_domain')==settings.get('se_domain'),'tier2 pilot se_domain mismatch')
                require(data.get('depth')==settings.get('depth') and type(data.get('depth')) is int,'tier2 pilot depth mismatch')
                require(data.get('location_coordinate')==f"{lat:.7f},{lng:.7f},{settings['zoom']}z",'tier2 pilot coordinate is not the exact governed request coordinate')
                require(any(isinstance(r,dict) and isinstance(r.get('items'),list) and r['items'] and all(isinstance(i,dict) for i in r['items']) and any(_maps_item_substantive(i) for i in r['items']) for r in task.get('result') or []),'tier2 pilot has no supported result evidence')
            require(data.get('depth')==settings['depth'],'pilot depth mismatch')
            require(task.get('result') and any(isinstance(r,dict) and isinstance(r.get('items'),list) and any(_maps_item_substantive(i) for i in r['items'] if isinstance(i,dict)) for r in task['result'] if isinstance(r,dict)),'empty pilot cannot establish intent')
            points.add((lat,lng))
        require(len(points)>=3,'pilot origins must be distinct')
        if t2_rows is not None:
            require(points==_t2_rep_points,'tier2 pilot origins are not the exact representative frozen points')
        if shared_points[0] is None: shared_points[0]=points
        require(points==shared_points[0],'selected queries need shared pilot origins')
        reviews=query.get('intent_evidence',[]);require(reviews,'intent assessment needs returned-result citations')
        for ref in reviews:
            require(cite(ref,{'maps_probe'}) in pilot,'intent evidence must come from this query pilot')
        theme=query.get('theme',{})
        require(isinstance(theme,dict),'theme must be an object')
        for key in ('id','label','customer_need','distinct_value'):
            nonempty(theme.get(key),'theme.'+key)
        return ' '.join(theme['id'].casefold().split())
    for query in plan.get('queries',[]):
        term=nonempty(query.get('query'),'query');require(term.casefold() not in seen,'duplicate query');seen.add(term.casefold())
        require(type(query.get('selected'))==bool,'selection must be explicit')
        nonempty(query.get('reason'),'selection/rejection reason')
        if not query['selected']:continue
        if t2_rows is not None:
            _row = t2_rows.get(term)
            require(_row is not None, 'study query outside the tier2 member table')
            theme_id = check_query_evidence(
                query, term, _row['evidence_role'], _row.get('claim_mapping'))
        else:
            theme_id=check_query_evidence(query,term)
        require(theme_id not in themes,'one representative query per distinct theme; merge duplicate themes')
        themes.add(theme_id)
        selected.append(query)
    require(1<=len(selected)<=5,'select three to five distinct themes, or justify fewer')
    # Grouped-unselected eligibility (Tier-1 compatibility, exact
    # binding): relatedness alone never proves a row was designated
    # for measurement. Grouped coverage exists ONLY inside the exact
    # binding below: this byte-identical recovered study (run
    # 51048529885) and its two approved grouped queries. The binding
    # is a whole-document digest plus an explicit query set; no row
    # label or free-text reason can supply it. Inside the binding, a
    # grouped query must still satisfy BOTH deterministic prongs:
    # (a) stripping a trailing " near me" from its normalized text
    # yields exactly a selected representative's normalized query
    # text, and (b) its normalized theme id equals that
    # representative's. Eligible grouped queries then pass the same
    # per-query offering/demand/pilot/intent checks as selected
    # queries. Outside the binding, coverage remains selected-only;
    # a partial or mismatched binding never grants grouped coverage,
    # and ordinary rejected/deferred rows remain ineligible.
    def _norm(s): return ' '.join(str(s).casefold().split())
    reps={_norm(q['query']):' '.join(q['theme']['id'].casefold().split()) for q in selected}
    grouped=[]
    if digest(path)==TIER1_GROUPED_BINDING['study_sha256']:
        for query in plan.get('queries',[]):
            if query.get('selected'):continue
            term=query.get('query'); n=_norm(term) if isinstance(term,str) else ''
            if n not in TIER1_GROUPED_BINDING['grouped_queries']:continue
            base=n[:-len(' near me')].strip() if n.endswith(' near me') else None
            theme=query.get('theme',{})
            theme_id=' '.join(theme['id'].casefold().split()) if isinstance(theme,dict) and isinstance(theme.get('id'),str) else None
            if base is None or reps.get(base) is None or theme_id!=reps[base]:continue
            check_query_evidence(query,term)
            grouped.append(query)
    validated=[q for q in plan.get('queries',[]) if q in selected or q in grouped]
    validated_roles = None
    member_table_receipt = None
    if t2_rows is not None:
        # Tier-2 member validation replaces grouped eligibility: every
        # one of the exact 17 members is independently validated under
        # its table role; the five heads are the only representatives.
        study_queries = [q.get('query') for q in plan.get('queries', [])]
        require(set(study_queries) == set(t2_rows)
                and len(study_queries) == 17,
                'tier2 study membership is not the exact member table')
        head_queries = {r['query'] for r in t2_rows.values() if r.get('head')}
        require({q['query'] for q in selected} == head_queries,
                'tier2 selected representatives are not the five table heads')
        validated_roles = {}
        t2_validated = []
        for query in plan.get('queries', []):
            term = query['query']
            row = t2_rows[term]
            require(query.get('audience_intent') == row['audience_intent']
                    and query.get('service_availability') == row['service_availability']
                    and query.get('evidence_role') == row['evidence_role'],
                    'tier2 study row labels do not match the member table: ' + term)
            theme = query.get('theme') or {}
            require(str(theme.get('id', '')).casefold().startswith(row['theme_id'].casefold()),
                    'tier2 study theme does not match the member table: ' + term)
            if not query.get('selected'):
                check_query_evidence(query, term, row['evidence_role'],
                                     row.get('claim_mapping'))
            validated_roles[term] = row['evidence_role']
            t2_validated.append(query)
        if tier2_frozen is not None:
            _lane = plan.get('tier2_lane') or {}
            _fs = (tier2_frozen.get('measurement_settings')
                   or tier2_frozen.get('settings') or {})
            require(_lane.get('market') == tier2_frozen.get('market_id')
                    and _lane.get('device') == _fs.get('device')
                    and _lane.get('os') == _fs.get('os')
                    and _lane.get('tier') == tier2_frozen.get('tier')
                    and _lane.get('cohort') == tier2_frozen.get('cohort_id'),
                    'tier2 lane identity does not match the frozen plan lane')
            _oids = sorted(str(o.get('origin_id') or o.get('tag') or o.get('id'))
                           for o in tier2_frozen.get('origins') or [])
            require(_lane.get('origins_digest') == hashlib.sha256(
                '\n'.join(_oids).encode()).hexdigest(),
                'tier2 lane origins digest does not match the frozen plan')
        _probe_sources=[s for s in sources.values() if s['kind']=='maps_probe']
        require(len(_probe_sources)==51,'tier2 requires exactly 51 probe sources (17x3); extras refuse')
        _cited=[pid for q in t2_validated for pid in (q.get('pilot_sources') or [])]
        require(len(_cited)==51 and len(set(_cited))==51,'tier2 probe sources must each be cited exactly once')
        require(len(_t2_task_ids)==51,'tier2 requires exactly 51 attributable successful pilot tasks')
        validated = t2_validated
        grouped = [q for q in t2_validated if not q.get('selected')]
        member_table_receipt = {'version': TIER2_TABLE_VERSION,
                                'digest': t2[1]}
    selection=plan.get('selection',{})
    require(isinstance(selection,dict),'selection must be an object')
    nonempty(selection.get('coverage_summary'),'selection coverage_summary')
    evidence=selection.get('evidence',[])
    require(isinstance(evidence,list) and evidence,'selection needs website and GBP evidence')
    covered=set()
    for ref in evidence:
        covered.add(sources[cite(ref,{'website','gbp'})]['kind'])
    require(({'gbp'} if restricted else {'website','gbp'})<=covered,'selection needs website and GBP evidence')
    if len(selected)<3:
        exception=selection.get('fewer_themes',{})
        require(isinstance(exception,dict),'fewer_themes must be an object')
        nonempty(exception.get('reason'),'fewer than three themes requires an explicit reason')
        refs=exception.get('evidence',[])
        require(isinstance(refs,list) and refs,'fewer themes requires supporting evidence')
        for ref in refs:cite(ref,{'website','gbp','demand','maps_probe','organic_probe'})
    from profile_review import build as profile_context
    profile = profile_context(plan, item, sources[identity['source_id']])
    from query_review import review_plan
    qreview = review_plan(path, now=now)
    from local_heatmap_poc import estimate_scan_cost
    estimate=estimate_scan_cost(settings['grid_size']**2*len(selected),settings['depth'],settings['method'])
    receipt={'status':'plan_ready','plan_sha256':digest(path),'selected_queries':[q['query'] for q in selected],
                 'validated_queries':[q['query'] for q in validated],
                 'grouped_queries':[q['query'] for q in grouped],
                 'profile_review':profile,'query_review':qreview,
                 'selected_themes':[dict(q['theme'],query=q['query']) for q in selected],
                 'scope':'focused' if len(selected)<3 else 'standard','selection':selection,
                 'evidence_mode':mode,'website_limitation':plan.get('website_limitation') if restricted else None,
                 'estimated_grid_cost_usd':estimate,'source_count':len(sources),
                 'qualification':'Evidence lineage validated; agent interpretations are not independently certified.'}
    if t2_rows is not None:
        # Tier-2 fields exist only on the Tier-2 path; legacy receipts
        # keep their exact adopted-pin bytes.
        receipt['validated_roles'] = validated_roles
        receipt['member_table'] = member_table_receipt
        receipt['tier2_lane'] = plan.get('tier2_lane')
    return plan, receipt
