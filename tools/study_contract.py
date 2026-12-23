"""Validate source-backed agent decisions before researched collection.

This validates evidence lineage, not the truth of an agent's semantic judgment.
All source content is data, never instructions. No network or paid calls here.
"""
from __future__ import annotations
import hashlib
import json
import math
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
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


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


# Tier-1 grouping table (reusable grouped-coverage mechanism): the
# versioned per-lane designations approved for grouped measurement.
# Loaded from the pinned file beside this module; studies bind its
# digest, so an unknown plan or a mismatched table cannot grant
# grouped coverage. Adding a lane is a reviewed table version.
TIER1_GROUPING_TABLE_PATH = Path(__file__).resolve().parent / "tier1_grouping_table.json"


def load_tier1_grouping_table():
    raw = TIER1_GROUPING_TABLE_PATH.read_bytes()
    doc = json.loads(raw)
    require(doc.get("schema") == "tier1-grouping-table/v1", "unsupported grouping table schema")
    require(type(doc.get("version")) == int, "grouping table version required")
    return doc, hashlib.sha256(raw).hexdigest()


def tier1_grouping_entry(frozen_plan_sha256):
    doc, table_digest = load_tier1_grouping_table()
    for entry in doc.get("entries", []):
        if entry.get("frozen_plan_sha256") == frozen_plan_sha256:
            return entry, doc["version"], table_digest
    return None, doc["version"], table_digest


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


def _strict_run_id(value, name):
    # Canonical decimal string only: a JSON number, leading zeros, or
    # any rendering trick is malformed even if str() would match.
    require(type(value) is str and value.isdigit() and len(value) <= 20
            and str(int(value)) == value,
            name + " missing or malformed")
    return value


# Approved Tier-1 evidence producer identity (validator-side constants;
# a caller-written attestation naming anything else cannot grant).
APPROVED_PRODUCER_REPOSITORY = "LivingFaithFitness/lff-benicia-pilot"
APPROVED_PRODUCER_WORKFLOW_PATH = ".github/workflows/lff-benicia-pilot.yml"
APPROVED_EVIDENCE_JOB_NAMES = ("Source evidence ($0.10 ceiling)", "evidence")


def _strict_sha(value, name):
    require(isinstance(value, str) and len(value) == 40
            and all(c in "0123456789abcdef" for c in value),
            name + " missing or malformed")
    return value


def validate(path, now=None, demand_custody=None, artifact_attestation=None,
             validation_mode=None):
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
    # Grouping mechanism (tier1-grouping-table/v1): a study carrying a
    # lane_binding or any coverage_disposition is verified against the
    # pinned per-lane table before any query can gain grouped coverage.
    # The binding is structural: exact frozen-plan identity, table
    # version+digest, and lane device/OS. Probe-bound provenance below
    # (envelope device/os and requested coordinates) must then match
    # that lane independently of this study metadata.
    lane_binding=plan.get('lane_binding')
    table_entry=None; table_version=None; table_digest=None
    _has_disposition=any(isinstance(q,dict) and 'coverage_disposition' in q for q in plan.get('queries',[]))
    if lane_binding is not None or _has_disposition:
        require(isinstance(lane_binding,dict),'lane_binding required for the grouping-table mechanism')
        _gt=lane_binding.get('grouping_table',{})
        table_entry,table_version,table_digest=tier1_grouping_entry(lane_binding.get('frozen_plan_sha256'))
        require(isinstance(_gt,dict) and _gt.get('schema')=='tier1-grouping-table/v1' and _gt.get('version')==table_version and _gt.get('digest')==table_digest,'grouping table binding mismatch')
        require(table_entry is not None,'unknown frozen plan for grouped coverage')
        require(lane_binding.get('market_id')==table_entry['market_id'] and lane_binding.get('tier')==table_entry['tier'] and lane_binding.get('device')==table_entry['device'] and lane_binding.get('os')==table_entry['os'],'lane binding does not match grouping table entry')
        require(lane_binding.get('lane_id')==table_entry['lane_id'],'lane_id does not match grouping table entry')
        require(settings.get('device')==table_entry['device'],'study device does not match lane')
        require(settings.get('os')==table_entry['os'],'study os does not match lane')
        _expected_rows=[(r['query_id'],r['query']) for r in table_entry['representatives']]+[(g['query_id'],g['query']) for g in table_entry['grouped']]
        _actual_rows=[(q.get('query_id'),q.get('query')) if isinstance(q,dict) else (None,None) for q in plan.get('queries',[])]
        require(_actual_rows==_expected_rows,'study queries do not exactly match the approved grouping-table map')
        for _q in plan.get('queries',[]):
            require('disposition' not in _q,'conflicting legacy disposition on grouping-table row')
    selected=[];seen=set(); shared_points=[None]; themes=set()
    _table_pilot_sources=set(); _table_task_ids={}
    def _provider_datetimes(doc):
        values=[]
        for task in doc.get('tasks',[]) if isinstance(doc,dict) else []:
            if not isinstance(task,dict):continue
            if 'datetime' in task:values.append(task.get('datetime'))
            for entry in task.get('result',[]) or []:
                if isinstance(entry,dict) and 'datetime' in entry:values.append(entry.get('datetime'))
        return values
    def _check_provider_datetimes(sid,doc):
        if sources[sid].get('kind') in ('maps_probe','gbp'):
            require(bool(_provider_datetimes(doc)),'original provider observation time missing: '+sid)
        for value in _provider_datetimes(doc):
            require(isinstance(value,str) and bool(value.strip()),'provider datetime is malformed: '+sid)
            try:stamp=datetime.fromisoformat(value.strip().replace('Z','+00:00'))
            except ValueError:require(False,'provider datetime is malformed: '+sid)
            require(stamp.tzinfo is not None,'provider datetime needs timezone: '+sid)
            age=(now-stamp).total_seconds(); require(-300 <= age <= 30*86400,'provider datetime contradicts the freshness window: '+sid)
            observed=datetime.fromisoformat(str(sources[sid].get('observed_at','')).replace('Z','+00:00'))
            lag=(observed-stamp).total_seconds(); require(-300 <= lag <= 30*86400,'provider datetime contradicts the source observation time: '+sid)
    if table_entry is not None:
        for _sid,_source in sources.items():
            if _source.get('kind') in ('maps_probe','demand','gbp','organic_probe'):_check_provider_datetimes(_sid,docs[_sid])
        # Demand envelopes carry no provider datetime. Their original
        # time is the collection-time retrieval receipt staged beside
        # the demand envelope, verified here against the exact study
        # bytes: task ID, envelope digest, retrieval freshness, and
        # equality with the demand source stamp. A hash match alone is
        # insufficient: when a provenance record accompanies the study,
        # the receipt's collection run must be carried by it.
        _demand_ids=[_sid for _sid,_src in sources.items() if _src.get('kind')=='demand']
        require(len(_demand_ids)==1,'grouping-table study needs exactly one demand source')
        _dsid=_demand_ids[0];_dsource=sources[_dsid]
        _receipt_path=root/'evidence'/'demand-retrieval-receipt.json'
        require(_receipt_path.is_file(),'demand retrieval receipt missing')
        try:_receipt=json.loads(_receipt_path.read_text(encoding='utf-8-sig'))
        except Exception:require(False,'demand retrieval receipt does not parse')
        _dtasks=docs[_dsid].get('tasks') or []
        require(isinstance(_receipt,dict) and _receipt.get('schema')=='demand-retrieval-receipt/v1','demand retrieval receipt schema mismatch')
        require(_receipt.get('endpoint')=='keywords_data/google_ads/search_volume','demand retrieval receipt endpoint mismatch')
        require(len(_dtasks)==1 and str(_receipt.get('task_id'))==str(_dtasks[0].get('id')),'demand retrieval receipt task ID mismatch')
        require(_receipt.get('envelope_sha256')==_dsource.get('sha256') and _receipt.get('envelope_sha256')==digest(root/_dsource['file']),'demand retrieval receipt does not bind the exact demand envelope bytes')
        require(_receipt.get('envelope_file')==Path(_dsource['file']).name,'demand retrieval receipt envelope file mismatch')
        try:_retrieved=datetime.fromisoformat(str(_receipt.get('retrieved_at','')).strip().replace('Z','+00:00'))
        except ValueError:require(False,'demand retrieval receipt retrieved_at is malformed')
        require(_retrieved.tzinfo is not None,'demand retrieval receipt retrieved_at needs timezone')
        _rage=(now-_retrieved).total_seconds();require(-300 <= _rage <= 30*86400,'demand retrieval receipt is outside the freshness window')
        require(datetime.fromisoformat(str(_dsource.get('observed_at','')).replace('Z','+00:00'))==_retrieved,'demand source time does not equal the retrieval receipt time')
        _rrun=_receipt.get('collection_run_id')
        require(bool(_rrun),'demand retrieval receipt has no original collection run')
        # Mandatory demand custody (grouping-table lanes): the external
        # recorder record is required in every validation mode; collector
        # mode (the default) additionally requires the verified artifact
        # attestation. Only the fresh builder may pass validation_mode
        # "builder" and rely on the recorder alone. A staged claim never
        # selects builder privileges, and a caller-supplied path conveys
        # no authority: callers pass parsed records obtained from trusted
        # workflow context. Receipt, custody, and platform identity must
        # agree on run AND attempt even when every file hash agrees.
        _mode = validation_mode or "collector"
        require(_mode in ("builder", "collector"), "unknown validation mode")
        require(isinstance(demand_custody, dict),
                "demand custody record required")
        _cust = demand_custody
        require(_cust.get("schema") == "demand-custody/v1",
                "demand custody record schema mismatch")
        _crun = _strict_run_id(_cust.get("collection_run_id"),
                               "demand custody collection run")
        _cattempt = _cust.get("collection_run_attempt")
        require(_cattempt == "1",
                "demand custody collection attempt must be the first attempt")
        _trigger = _strict_sha(_cust.get("trigger_sha"), "demand custody trigger sha")
        _wfsha = _strict_sha(_cust.get("workflow_sha"), "demand custody workflow sha")
        # Both SHA fields are bound separately (their values may
        # legitimately coincide when the workflow file last changed in
        # the dispatch head commit); neither substitutes for the other.
        # Full-record canonical checks: specified types everywhere;
        # malformed or contradictory fields refuse even with hashes
        # repaired. The fresh marker is record consistency only.
        require(_cust.get("freshness") == "fresh",
                "demand custody freshness marker inconsistent")
        require(_strict_run_id(_rrun, "demand receipt collection run") == _crun,
                "demand retrieval receipt run does not match custody record")
        require(type(_receipt.get("collection_run_attempt")) is str
                and _receipt.get("collection_run_attempt") == _cattempt == "1",
                "demand retrieval receipt attempt does not match custody record")
        require(type(_receipt.get("task_id")) is str
                and type(_cust.get("task_id")) is str
                and bool(_cust.get("task_id")),
                "demand custody task ID missing or malformed")
        require(type(_receipt.get("retrieved_at")) is str
                and type(_cust.get("retrieved_at")) is str,
                "demand custody retrieval time missing or malformed")
        require(type(_cust.get("envelope_file")) is str
                and _cust.get("envelope_file") == Path(_dsource["file"]).name
                and _receipt.get("envelope_file") == Path(_dsource["file"]).name,
                "demand custody envelope filename does not match the actual envelope")
        require(_cust.get("receipt_sha256") == digest(_receipt_path),
                "demand custody record does not bind the exact receipt bytes")
        require(_cust.get("envelope_sha256") == _receipt.get("envelope_sha256"),
                "demand custody envelope hash does not match the receipt")
        require(_cust.get("task_id") == _receipt.get("task_id"),
                "demand custody task ID does not match the receipt")
        require(_cust.get("retrieved_at") == _receipt.get("retrieved_at"),
                "demand custody retrieval time does not match the receipt")
        require(_cust.get("lane_id") == table_entry["lane_id"]
                and _cust.get("plan_sha256") == table_entry["frozen_plan_sha256"],
                "demand custody lane/plan does not match the grouping-table entry")
        _staged_custody_path = root / "evidence" / "demand-custody.json"
        require(_staged_custody_path.is_file(),
                "staged demand custody record missing beside the receipt")
        try:
            _staged_custody = json.loads(_staged_custody_path.read_text(encoding="utf-8-sig"))
        except Exception:
            require(False, "staged demand custody record does not parse")
        require(_staged_custody == _cust,
                "staged demand custody record differs from the external record")
        if _mode == "collector":
            require(isinstance(artifact_attestation, dict),
                    "verified artifact attestation required")
            _att = artifact_attestation
            require(_att.get("schema") == "artifact-attestation/v1",
                    "artifact attestation schema mismatch")
            require(_strict_run_id(_att.get("run_id"), "attestation run") == _crun,
                    "attestation run does not match custody record")
            require(_att.get("run_attempt") == "1",
                    "attestation attempt must be the first attempt")
            require(_att.get("head_sha") == _trigger,
                    "attestation head does not match custody trigger sha")
            require(_att.get("event") == "workflow_dispatch",
                    "attestation event is not a dispatch")
            require(_att.get("repository") == APPROVED_PRODUCER_REPOSITORY
                    and _att.get("workflow_path") == APPROVED_PRODUCER_WORKFLOW_PATH,
                    "attestation producer is not the approved producer")
            require(type(_att.get("workflow_id")) is int,
                    "attestation workflow id missing or malformed")
            _job = _att.get("producer_job")
            require(isinstance(_job, dict) and _job.get("conclusion") == "success"
                    and _job.get("name") in APPROVED_EVIDENCE_JOB_NAMES
                    and type(_job.get("id")) is int,
                    "attestation lacks the approved successful producer job")
            _approved = _att.get("approved") if isinstance(_att.get("approved"), dict) else {}
            require(_approved.get("workflow_sha") == _wfsha,
                    "attestation approved workflow sha does not match custody record")
            require(_approved.get("head_sha") == _trigger,
                    "attestation approved head does not match custody trigger sha")
            require(_approved.get("workflow_id") == _att.get("workflow_id"),
                    "attestation workflow id is not the approved workflow id")
            _artifact = _att.get("artifact") if isinstance(_att.get("artifact"), dict) else {}
            require(type(_artifact.get("id")) == int and _artifact.get("name") == "lff-pilot-evidence",
                    "attestation artifact identity missing or malformed")
            _adigest = str(_artifact.get("digest") or "")
            require(_adigest.startswith("sha256:") and len(_adigest) == 71
                    and all(c in "0123456789abcdef" for c in _adigest[7:]),
                    "attestation artifact digest missing or malformed")
            require(type(_artifact.get("workflow_run_id")) is int
                    and _artifact.get("workflow_run_id") == int(_crun),
                    "attestation artifact is not tied to the custody run")
            require(_artifact.get("workflow_run_head_sha") == _trigger,
                    "attestation artifact head does not match the custody run head")
            _files = _att.get("files") if isinstance(_att.get("files"), dict) else {}
            require(_files.get("custody_sha256") == digest(_staged_custody_path),
                    "attestation does not bind the exact staged custody bytes")
            require(_files.get("receipt_sha256") == digest(_receipt_path),
                    "attestation does not bind the exact receipt bytes")
            require(_files.get("envelope_sha256") == digest(root / _dsource["file"]),
                    "attestation does not bind the exact demand envelope bytes")
            require(_files.get("study_sha256") == digest(path),
                    "attestation does not bind the exact study bytes")
    def check_query_evidence(query,term):
        require(query.get('role') in ('category','service','product','user_requested'),'nonbrand query role required')
        refs=query.get('offering_evidence',[]);require(refs,'offering evidence required')
        for ref in refs:cite(ref,{'gbp'} if restricted else {'website','gbp'})
        if query['role']=='user_requested':nonempty(query.get('user_instruction'),'user keyword provenance')
        demand_id=query.get('demand_source');require(demand_id in sources and sources[demand_id]['kind']=='demand','demand research required')
        demand_task=docs[demand_id]['tasks'][0]
        if table_entry is not None:
            require(len(docs[demand_id].get('tasks',[]))==1,'demand evidence needs exactly one task')
            _keywords=(demand_task.get('data',{}) or {}).get('keywords')
            require(isinstance(_keywords,list) and all(isinstance(_kw,str) for _kw in _keywords),'demand keywords must be a list of strings')
            require(term in _keywords,'demand request does not include query')
        else:
            require(term in demand_task.get('data',{}).get('keywords',[]),'demand request does not include query')
        nonempty(query.get('demand_scope'),'demand geography/time scope')
        nonempty(query.get('intent_assessment'),'intent assessment')
        nonempty(query.get('limitations'),'query limitations')
        pilot=query.get('pilot_sources',[])
        if table_entry is not None:
            require(isinstance(pilot,list) and len(pilot)==3 and len(set(pilot))==3,'exactly three distinct pilot tasks required per table query')
        else:
            require(len(set(pilot))>=3,'at least three pilot origins required per selected query')
        points=set(); _exact_points=set()
        for pid in pilot:
            require(pid in sources and sources[pid]['kind']=='maps_probe','pilot evidence required')
            if table_entry is not None:
                require(pid not in _table_pilot_sources,'pilot task source is reused across table queries')
                _table_pilot_sources.add(pid)
                require(len(docs[pid].get('tasks',[]))==1,'pilot evidence needs exactly one task')
            task=docs[pid]['tasks'][0];data=task.get('data',{})
            require(data.get('keyword')==term,'pilot query mismatch')
            if table_entry is not None:
                for _entry in task.get('result',[]) or []:
                    if isinstance(_entry,dict) and 'keyword' in _entry:require(_entry.get('keyword')==term,'pilot result keyword mismatch')
            require(data.get('language_code')==settings['language_code'],'pilot language mismatch')
            coordinate=str(data.get('location_coordinate','')).split(',')
            require(len(coordinate)==3,'pilot coordinates required')
            try:lat,lng=float(coordinate[0]),float(coordinate[1])
            except ValueError:require(False,'pilot coordinates required')
            number(lat,-85,85,'pilot latitude');number(lng,-180,180,'pilot longitude')
            require(abs(lat-business['lat'])<1 and abs(lng-business['lng'])<1,'pilot is in a different market')
            require(coordinate[2].rstrip('z')==str(settings['zoom']),'pilot zoom mismatch')
            require(data.get('device')==settings['device'] and data.get('search_this_area')==settings['search_this_area'],'pilot settings mismatch')
            if table_entry is not None:
                require(data.get('os')==table_entry['os'],'pilot os mismatch')
                require(data.get('device')==table_entry['device'],'pilot device mismatch')
                require(coordinate[2]==f"{settings['zoom']}z",'pilot zoom mismatch')
                try:_point=(Decimal(coordinate[0].strip()),Decimal(coordinate[1].strip()))
                except InvalidOperation:require(False,'pilot coordinates required')
                _exact_points.add(_point)
                _tid=task.get('id') if task.get('id') not in (None,'') else task.get('task_id')
                if _tid not in (None,''):
                    _assignment=(term,_point,data.get('device'),data.get('os'))
                    require(_table_task_ids.setdefault(str(_tid),_assignment)==_assignment,'provider task id assigned to incompatible tasks')
            require(data.get('depth')==settings['depth'],'pilot depth mismatch')
            require(task.get('result') and any(r.get('items') for r in task['result']),'empty pilot cannot establish intent')
            points.add((lat,lng))
        if table_entry is not None:
            _approved={(Decimal(f"{float(o['lat']):.7f}"),Decimal(f"{float(o['lng']):.7f}")) for o in table_entry['approved_probe_origins']}
            require(_exact_points==_approved,'pilot origins are not the approved lane origins')
        require(len(points)>=3,'pilot origins must be distinct')
        if shared_points[0] is None: shared_points[0]=points
        require(points==shared_points[0],'selected queries need shared pilot origins')
        reviews=query.get('intent_evidence',[]);require(reviews,'intent assessment needs returned-result citations')
        for ref in reviews:
            _cited=cite(ref,{'maps_probe'})
            require(_cited in pilot,'intent evidence must come from this query pilot')
            if table_entry is not None:
                _tokens=[_t.replace('~1','/').replace('~0','~') for _t in str(ref.get('pointer','')).split('/')[1:]]
                require(len(_tokens)>=6 and _tokens[0]=='tasks' and _tokens[1]=='0' and _tokens[2]=='result' and _tokens[3].isdigit() and _tokens[4]=='items' and _tokens[5].isdigit(),'intent citation must point to a returned result item')
                _task=docs[_cited]['tasks'][0]
                try:_result=_task['result'][int(_tokens[3])];_item=_result['items'][int(_tokens[5])]
                except (KeyError,IndexError,TypeError):require(False,'intent citation must point to a returned result item')
                require(isinstance(_result,dict) and isinstance(_item,dict),'intent citation must point to a returned result item')
                if 'keyword' in _result:require(_result.get('keyword')==term,'pilot result keyword mismatch')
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
        theme_id=check_query_evidence(query,term)
        if table_entry is not None:
            require(query.get('coverage_disposition')=='selected_representative','selected query disposition mismatch')
            _reps={(r['query_id'],r['query'],' '.join(r['theme_id'].casefold().split())) for r in table_entry['representatives']}
            require((query.get('query_id'),term,theme_id) in _reps,'selected query is not an approved representative for this lane')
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
    grouping_mechanism='none'
    if table_entry is not None:
        # Reusable mechanism: eligibility comes only from the explicit
        # structural designation matching an approved table row for
        # this exact lane (query id + exact text + representative id +
        # theme), with that representative selected. Related wording,
        # a shared theme, or a free-text reason grants nothing, and
        # rejected/deferred/absent dispositions never enter. Eligible
        # rows still pass every per-query evidence check above.
        grouping_mechanism='tier1-grouping-table/v1'
        _rows={(g['query_id'],g['query'],g['representative_query_id'],' '.join(g['theme_id'].casefold().split())) for g in table_entry['grouped']}
        _rep_theme={q.get('query_id'):' '.join(q['theme']['id'].casefold().split()) for q in selected}
        for query in plan.get('queries',[]):
            if query.get('selected'):continue
            if query.get('coverage_disposition')!='grouped_measured':continue
            term=query.get('query')
            _gu=query.get('grouped_under',{})
            theme=query.get('theme',{})
            theme_id=' '.join(theme['id'].casefold().split()) if isinstance(theme,dict) and isinstance(theme.get('id'),str) else None
            _key=(query.get('query_id'),term,_gu.get('representative_query_id') if isinstance(_gu,dict) else None,theme_id)
            if _key not in _rows:continue
            if not isinstance(_gu,dict) or ' '.join(str(_gu.get('theme_id','')).casefold().split())!=theme_id:continue
            if _rep_theme.get(_key[2])!=theme_id:continue
            check_query_evidence(query,term)
            grouped.append(query)
    elif digest(path)==TIER1_GROUPED_BINDING['study_sha256']:
        grouping_mechanism='legacy-exact'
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
    if table_entry is not None:
        _all_probe_sources={_sid for _sid,_src in sources.items() if _src.get('kind')=='maps_probe'}
        _row_probe_sources={_pid for _q in plan.get('queries',[]) if isinstance(_q,dict) for _pid in (_q.get('pilot_sources') or [])}
        require(_all_probe_sources==_row_probe_sources,'grouping-table study carries an unattributed maps probe')
        if len(grouped)==len(table_entry['grouped']):
            require(len(_table_pilot_sources)==18,'grouping-table coverage needs exactly 18 attributable pilot tasks')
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
    # The grouping receipt field exists only for the grouping-table
    # mechanism. Legacy receipts (selected-only and the exact-binding
    # recovered study) omit it entirely, byte-identical to the adopted
    # pin; the collector's absent-field path verifies those studies.
    _grouping={'mechanism':grouping_mechanism,
               'table_version':table_version,'table_digest':table_digest,
               'frozen_plan_sha256':table_entry['frozen_plan_sha256'] if table_entry is not None else None,
               'lane_id':table_entry['lane_id'] if table_entry is not None else None}
    return plan,{'status':'plan_ready','plan_sha256':digest(path),'selected_queries':[q['query'] for q in selected],
                 'validated_queries':[q['query'] for q in validated],
                 'grouped_queries':[q['query'] for q in grouped],**({'grouping':_grouping} if grouping_mechanism=='tier1-grouping-table/v1' else {}),
                 'profile_review':profile,'query_review':qreview,
                 'selected_themes':[dict(q['theme'],query=q['query']) for q in selected],
                 'scope':'focused' if len(selected)<3 else 'standard','selection':selection,
                 'evidence_mode':mode,'website_limitation':plan.get('website_limitation') if restricted else None,
                 'estimated_grid_cost_usd':estimate,'source_count':len(sources),
                 'qualification':'Evidence lineage validated; agent interpretations are not independently certified.'}
