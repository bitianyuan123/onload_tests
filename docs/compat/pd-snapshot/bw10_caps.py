"""Read live URMA limits without changing devices. Redact local device names in the report."""
import argparse
import json
from pathlib import Path
import re

from bw5_native import check

CAPS = ("max_jfr_depth","max_jfs_sge","max_jfs_rsge","max_jfc_depth","max_jfs_depth","max_jfr_sge",
        "max_jetty","max_jfs","max_jfc","max_read_size","max_msg_size")


def live_caps(device, sys_class=Path("/sys/class")):
    check(re.fullmatch(r"(?:udma|bonding_dev_)[\w-]+",device), "unsupported device name")
    values = {}
    for field in CAPS:
        for driver in ("ubcore","uburma"):
            try:
                raw = (sys_class/driver/device/field).read_text().strip()
            except (PermissionError, FileNotFoundError):
                continue
            check(re.fullmatch(r"[0-9]+|0[xX][\da-fA-F]+",raw),"invalid capability "+field)
            values[field] = int(raw,16 if raw.lower().startswith("0x") else 10)
            break
    return values


def check_plan(plan, cfg, sys_class=Path("/sys/class")):
    c=plan["config"]
    check(plan["status"]=="preview" and c["tool"]=="sparse", "need a raw preview")
    result=[]
    aliases=c["paths"].split(",")
    devices=[cfg["paths"][a][0] for a in aliases]
    for alias in aliases:
        device,_=cfg["paths"][alias]
        caps=live_caps(device,sys_class)
        local_sge=13 if c.get("ds_jfs") else c.get("jfs_sge") or max(c["group"], 1+int(c["split"]))
        requested_sq=devices.count(device)*c["jettys"]
        required=dict(max_jetty=requested_sq,max_jfc=2*requested_sq,max_jfs_sge=local_sge,max_jfs_rsge=1,max_jfs_depth=c["jfs"],max_jfc_depth=c["jfc"])
        if "jfr" in c:
            required["max_jfr_depth"] = c["jfr"]
        if c["op"]=="read":
            required["max_read_size"]=c["bytes"]*(3 if c["gap"] else 1)
        else:
            required["max_msg_size"]=c["bytes"]*(c.get("pack_rows") or local_sge)
        bad={k:v for k,v in required.items() if k in caps and v>caps[k]}
        unknown=sorted(set(required)-caps.keys())
        active_jfc = c["issuers"] if c.get("shared_jfc") else c["jettys"]
        result.append(dict(active_send_jfc=active_jfc,budget_per_send_jfc=c["depth"]//active_jfc,alias=alias,caps=caps,requested=required,exceeded=bad,unknown=unknown,
                           queues=c["jettys"],issuers=c["issuers"],budget_per_sq=c["depth"]//c["jettys"],
                           min_free_sq=c["jfs"]-c["depth"]//c["jettys"]))
    return dict(side=plan["side"],trial=c["trial"],shape_sha256=plan["shape_sha256"],endpoints=result)


if __name__=="__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("preview",type=Path)
    ap.add_argument("paths",type=Path)
    args=ap.parse_args()
    out=check_plan(json.loads(args.preview.read_text()),json.loads(args.paths.read_text()))
    print(json.dumps(out,separators=(",",":")))
    check(not any(r["exceeded"] for r in out["endpoints"]), "configured limit exceeds reported capability")
