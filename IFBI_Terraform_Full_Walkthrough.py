# Databricks notebook source
# MAGIC %md
# MAGIC # IFBI — Terraform from installation to live DEV demonstration
# MAGIC
# MAGIC **Run this notebook cell by cell.** This is the complete walkthrough; no additional toolkit is required.
# MAGIC
# MAGIC ### What we will demonstrate
# MAGIC 1. Install Terraform and explain IaC, providers, modules, init, plan, apply and state.
# MAGIC 2. **Example 1:** Use the existing IFBI SQL warehouse module to create a small dedicated Pro SQL warehouse in DEV.
# MAGIC 3. **Example 2:** Use the existing IFBI tagging module to validate tags, update a Project tag on the same warehouse, and roll it back.
# MAGIC 4. Clean up the demo warehouse after approval.
# MAGIC
# MAGIC **Compute requirement:** This is a Python notebook. Run it on approved Python-capable Databricks compute or an approved VDI/CI Terraform runner with Python. A Pro SQL warehouse cannot execute Python or install Terraform. Do NOT enable a new compute service without IFBI approval.
# MAGIC
# MAGIC The only live resource we intend to create is a dedicated DEV X-Small PRO warehouse, one cluster, 10-minute idle auto-stop. Creating it may incur cost. Every apply is disabled by default. Only enable the relevant apply switch after review by the platform/change owner.
# MAGIC
# MAGIC No production state or existing warehouse is modified. The notebook reads the existing framework modules and uses an isolated local demo root.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. What is Infrastructure as Code?
# MAGIC
# MAGIC IaC describes the intended configuration of infrastructure in version-controlled code.
# MAGIC
# MAGIC Terraform reads that configuration, compares it to the remote resources and the state, then proposes the changes required to reach the desired configuration.
# MAGIC
# MAGIC | Terraform command | What to explain |
# MAGIC |---|---|
# MAGIC | version | Verify Terraform is installed |
# MAGIC | init | Set up the provider, modules and backend |
# MAGIC | validate | Validate the configuration |
# MAGIC | plan | Preview changes before making them |
# MAGIC | apply | Execute the reviewed plan |
# MAGIC | state list | Show the resource addresses Terraform manages |
# MAGIC
# MAGIC A provider is Terraform's API integration. A resource is a managed cloud object. A module is a reusable group of resources and rules. Our framework is already built from reusable modules.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Install Terraform CLI
# MAGIC
# MAGIC This step works independently of Databricks credentials. We first reuse an approved Terraform executable if already installed. If not, the notebook downloads a pinned Linux binary from HashiCorp's official release endpoint and checks the published SHA-256 before installation.
# MAGIC
# MAGIC If IFBI blocks public internet, ask the platform team for the approved Terraform executable or release ZIP plus trusted checksum, then enter its path in the cell. Do not bypass network or software approval controls. Terraform needs an approved provider registry/mirror later.

# COMMAND ----------

from pathlib import Path
import os, platform, subprocess, shutil, tempfile, hashlib, zipfile, io, urllib.request
import json, re, sys, stat
from urllib.parse import urlparse

TF_VERSION = "1.10.5"     # use the IFBI-approved version, minimum 1.10
APPROVED_TF_BINARY = ""    # optional absolute path to an already-approved Terraform binary
APPROVED_TF_ZIP = ""       # optional official/approved offline release ZIP
APPROVED_ZIP_SHA256 = ""   # trusted checksum of that offline ZIP
ALLOW_OFFICIAL_DOWNLOAD = True  # set False if your workplace blocks or has not approved public releases

# Private local install folder, not a system-wide install. No sudo.
install_dir = Path(tempfile.mkdtemp(prefix="ifbi-terraform-bin-"))
os.chmod(install_dir, 0o700)

def install_terraform():
    if APPROVED_TF_BINARY:
        candidate = Path(APPROVED_TF_BINARY).expanduser()
        if not candidate.is_file() or not os.access(candidate, os.X_OK):
            raise RuntimeError("APPROVED_TF_BINARY must point to an executable approved Terraform binary.")
        return str(candidate.resolve())
    installed = shutil.which("terraform")
    if installed and not APPROVED_TF_ZIP:
        print("Terraform is already installed; using approved PATH executable.")
        return str(Path(installed).resolve())

    if platform.system() != "Linux":
        raise RuntimeError("Auto-install is for Linux Databricks compute. On VDI, set APPROVED_TF_BINARY.")
    arch = {"x86_64":"amd64", "aarch64":"arm64", "arm64":"arm64"}.get(platform.machine().lower())
    if not arch:
        raise RuntimeError("Unsupported CPU architecture. Supply approved Terraform binary.")
    filename = f"terraform_{TF_VERSION}_linux_{arch}.zip"
    if APPROVED_TF_ZIP:
        if not re.fullmatch(r"[a-fA-F0-9]{64}", APPROVED_ZIP_SHA256):
            raise RuntimeError("Set APPROVED_ZIP_SHA256 to the checksum supplied by the approved software source.")
        archive = Path(APPROVED_TF_ZIP).expanduser().read_bytes()
        expected = APPROVED_ZIP_SHA256.lower()
    else:
        if not ALLOW_OFFICIAL_DOWNLOAD:
            raise RuntimeError("Download disabled. Supply the approved Terraform executable or ZIP.")
        release = f"https://releases.hashicorp.com/terraform/{TF_VERSION}/"
        print("Downloading official HashiCorp release:", filename)
        try:
            with urllib.request.urlopen(release + f"terraform_{TF_VERSION}_SHA256SUMS", timeout=60) as response:
                checksums = response.read().decode("utf-8")
            expected = next(line.split()[0].lower() for line in checksums.splitlines()
                            if len(line.split()) == 2 and line.split()[1].lstrip("*") == filename)
            with urllib.request.urlopen(release + filename, timeout=120) as response:
                archive = response.read()
        except Exception as exc:
            raise RuntimeError("Terraform download/checksum failed. If public access is blocked, ask "
                               "the platform team for an approved binary or a ZIP with checksum, "
                               "set the fields above, and rerun this cell. "
                               f"Error type: {type(exc).__name__}") from None

    actual = hashlib.sha256(archive).hexdigest()
    if actual != expected:
        raise RuntimeError("Terraform ZIP checksum failed. Installation stopped.")
    print("PASS: Terraform ZIP SHA-256 matches the trusted release checksum.")
    # Extract just the expected binary, not arbitrary archive paths.
    with zipfile.ZipFile(io.BytesIO(archive)) as z:
        binary = z.read("terraform")
    destination = install_dir / "terraform"
    destination.write_bytes(binary)
    destination.chmod(0o700)
    print("Terraform installed in temporary private executable folder.")
    return str(destination)

TF = install_terraform()
version_result = subprocess.run([TF, "version"], capture_output=True, text=True, timeout=30)
if version_result.returncode != 0:
    raise RuntimeError("Terraform binary could not execute on this compute.")
print("$ terraform version")
print(version_result.stdout)
version_match = re.search(r"Terraform v(\d+)\.(\d+)", version_result.stdout)
assert version_match and tuple(map(int, version_match.groups())) >= (1,10), "Use Terraform >= 1.10."

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Locate the Terraform framework already in the workspace
# MAGIC
# MAGIC The repo contains our actual reusable modules. We do not install another framework.
# MAGIC
# MAGIC We will call the existing sql_warehouses module, which calls the existing tagging module internally. The notebook copies only their configuration files into a private, isolated demo root. No existing state, Terraform project or config is changed.
# MAGIC
# MAGIC If the location is different, edit the folder path below. Use the path containing your existing Terraform directory.

# COMMAND ----------

FRAMEWORK_ROOT = Path("/Workspace/Shared/IFBI_Databricks_Self_Service_Application")
locations = [
    FRAMEWORK_ROOT / "terraform/deploy/modules",
    FRAMEWORK_ROOT / "terraform/modules",
    FRAMEWORK_ROOT / "modules",
    FRAMEWORK_ROOT,
]
MODULES = next((p for p in locations
                if (p / "tagging/main.tf").is_file()
                and (p / "sql_warehouses/main.tf").is_file()), None)

if MODULES is None:
    raise FileNotFoundError(
        "Could not find tagging/main.tf and sql_warehouses/main.tf. "
        "Update FRAMEWORK_ROOT to the existing Terraform checkout in DEV, not the notebook path."
    )
print("Located existing framework:", MODULES)
print("Tagging module:", MODULES / "tagging/main.tf")
print("SQL warehouse module:", MODULES / "sql_warehouses/main.tf")
print("Other existing modules:", ", ".join(sorted(p.name for p in MODULES.iterdir() if p.is_dir())))
# Show only the reusable module source files; no state/credentials are loaded.
print("\n--- Actual tagging module ---")
print((MODULES / "tagging/main.tf").read_text())
print("\n--- Actual SQL warehouse module ---")
print((MODULES / "sql_warehouses/main.tf").read_text())

# Common CLI helper. These work before any Databricks authentication.
# Clear inherited Terraform CLI flags that could silently change the demo's behavior.
tf_env = {k:v for k,v in os.environ.items()
          if not k.startswith(("TF_CLI_ARGS","TF_VAR_","TF_LOG"))
          and k not in {"TF_DATA_DIR","TF_WORKSPACE"}}
tf_env.update(TF_INPUT="0",TF_IN_AUTOMATION="1",TF_WORKSPACE="default")
secrets_to_redact = [v for k,v in tf_env.items()
                     if ("SECRET" in k or "TOKEN" in k or "PASSWORD" in k or "AWS_ACCESS_KEY" in k) and v]
def redact(text):
    for value in secrets_to_redact:
        text = text.replace(value,"[REDACTED]")
    # Avoid exposing bearer credentials and explicit secret-shaped settings in errors.
    text = re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+",r"\1[REDACTED]",text)
    text = re.sub(r"(?i)((?:token|password|client_secret|secret_key)\s*[:=]\s*)[^\s,;]+",r"\1[REDACTED]",text)
    return text

def tf(folder,*args,allowed=(0,),show=True,env=None):
    print("$ terraform"," ".join(map(str,args)))
    result = subprocess.run([TF,*map(str,args)],cwd=str(folder),env=tf_env if env is None else env,
                            capture_output=True,text=True,timeout=900)
    if result.returncode not in allowed:
        # Show useful but bounded redacted errors, never raw state/plan JSON.
        diagnostics = redact(result.stderr or result.stdout)
        print(diagnostics[-3500:])
        raise RuntimeError(f"Terraform {args[0]} failed with exit {result.returncode}. Fix the reported error and rerun the cell.")
    if show:
        print(redact(result.stdout)[-3500:])
    return result

def file_sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()

def copy_module(module,target):
    source = MODULES / module
    target.mkdir(parents=True,exist_ok=True)
    for path in sorted(source.glob("*.tf")) + sorted(source.glob("*.tf.json")):
        dest = target / path.name
        shutil.copy2(path,dest)
        assert file_sha(path) == file_sha(dest), "Module copy verification failed."


# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Configure Terraform for actual IFBI DEV
# MAGIC
# MAGIC Enter your approved DEV workspace ID, resource tags and demo name. If config/environments/dev.json contains a real configured environment, we can reuse its host and base tags. Do not treat sample values as approved.
# MAGIC
# MAGIC **Authentication:** Select an existing authorized Databricks profile/injected OAuth environment, or use an approved DEV service principal/legacy PAT held in a Databricks secret scope. No credentials are shown, stored in Terraform inputs, or copied from notebook context.
# MAGIC
# MAGIC **State:** Run the plan even if STATE_DIRECTORY is blank. Live applies require a private persistent local state directory approved for this demonstration, e.g. an authorized secured runner directory. A local state file is adequate for a small isolated demo; the normal shared multi-environment framework should instead use a configured encrypted, versioned and locked remote backend. Do not put raw state/plan files in a Git repository or a shared workspace folder. Temporary notebook driver storage is not persistent.

# COMMAND ----------

# --- Fill in the approved DEV values (no secrets here) ---
DEV_HOST = ""              # exact approved DEV https://...cloud.databricks.com (or configured dev.json)
DEV_WORKSPACE_ID = ""      # numeric workspace ID, independently verify in DEV
DEMO_NAME = "ifbi-tf-demo-dev-01"  # unique, approved, stable name
TEAM = ""                 # approved Team value (or configured DEV base tag)
COST_CENTER = ""           # approved finance cost centre
APPLICATION = ""           # approved application
PROJECT = ""               # original approved Project
NEW_PROJECT = ""           # another approved Project, used only for the tagging example
MANAGED_BY = "dataops-toolkit"

# All examples use a private, independent state root. Leave blank for plan-only.
# A persistent private directory may be supplied on an approved DEV runner.
STATE_DIRECTORY = ""       # approved durable local parent; do not enter original framework's state path
PERSISTENT_STATE_APPROVED = False

# Databricks authentication: "environment", "oauth_secret", or "pat_secret".
# environment: existing DATABRICKS_* environment variables or approved config profile.
# oauth_secret: DEV Service Principal OAuth M2M in an approved secret scope.
# pat_secret: existing authorized PAT in an approved secret scope, only if policy permits.
AUTH_MODE = "environment"
AUTH_PROFILE = ""           # optional existing profile name
SECRET_SCOPE = ""
CLIENT_ID_SECRET_KEY = ""
CLIENT_SECRET_KEY = ""
TOKEN_SECRET_KEY = ""
# Optional approved provider version / mirror; pinned range matches original framework root.
PROVIDER_VERSION = ">= 1.80, < 2.0"

config_file = FRAMEWORK_ROOT / "config/environments/dev.json"
dev_cfg = json.loads(config_file.read_text()) if config_file.is_file() else {}
configured = dev_cfg.get("environment") == "dev" and dev_cfg.get("configured") is True
if configured:
    configured_host = dev_cfg.get("workspace_host","").rstrip("/")
    if DEV_HOST and DEV_HOST.rstrip("/") != configured_host:
        raise RuntimeError("Entered host differs from the approved configured DEV host.")
    DEV_HOST = configured_host
    approved_base = dict(dev_cfg.get("base_tags",{}))
    TEAM = TEAM or approved_base.get("Team","")
    MANAGED_BY = approved_base.get("ManagedBy",MANAGED_BY)
    if TEAM not in dev_cfg.get("allowed_teams",[]):
        raise RuntimeError("TEAM is not in the approved DEV team registry.")
    if COST_CENTER not in dev_cfg.get("allowed_cost_centers",[]):
        raise RuntimeError("COST_CENTER is not in the approved DEV finance registry.")
    if "X-Small" not in dev_cfg.get("allowed_warehouse_sizes",[]):
        raise RuntimeError("X-Small is not in the approved DEV warehouse sizes.")
else:
    approved_base = {}
    print("No configured DEV environment registry found. Use independently approved DEV host, IDs and tags.")
    print("An unconfigured sample is not authority for live deployment; platform approval is still required.")

DEV_HOST = DEV_HOST.rstrip("/")
u = urlparse(DEV_HOST)
assert u.scheme == "https" and u.hostname and u.hostname.endswith(".cloud.databricks.com") and u.path in ("","/") and not u.query and not u.fragment and not u.username, "Enter the exact approved AWS Databricks DEV workspace URL."
assert re.fullmatch(r"[0-9]+",str(DEV_WORKSPACE_ID)), "Enter the confirmed numeric DEV workspace ID."
assert re.fullmatch(r"ifbi-tf-demo-dev-[a-z0-9-]{2,36}", DEMO_NAME), "Use a unique ifbi-tf-demo-dev-... name."
for key,value in {"Team":TEAM,"CostCenter":COST_CENTER,"Application":APPLICATION,"Project":PROJECT,"ManagedBy":MANAGED_BY}.items():
    assert re.fullmatch(r"[A-Za-z0-9+_.,:@=\-]{1,100}",str(value)), f"Enter an approved nonblank {key} value."
assert not COST_CENTER.upper().startswith(("DEMO","EXAMPLE")), "Replace sample CostCenter with the approved Finance value."
if NEW_PROJECT:
    assert NEW_PROJECT != PROJECT and re.fullmatch(r"[A-Za-z0-9+_.,:@=\-]{1,100}",NEW_PROJECT), "NEW_PROJECT must be another approved value."

BASE_TAGS = {**approved_base,"Env":"dev","Team":TEAM,"ManagedBy":MANAGED_BY}
RESOURCE_TAGS = {"Team":TEAM,"CostCenter":COST_CENTER,"Application":APPLICATION,"Project":PROJECT}
def merged_tags(project):
    return {**BASE_TAGS,"WorkloadType":"sql",**RESOURCE_TAGS,"Project":project}
assert len(merged_tags(PROJECT)) <= 18, "Framework's conservative 18 user-tag limit exceeded."
print("Configured resource name:", DEMO_NAME)
print("Expected tags:", merged_tags(PROJECT))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Authenticate and confirm the approved DEV workspace
# MAGIC
# MAGIC Terraform and the Databricks SDK use the same approved unified-authentication configuration.
# MAGIC
# MAGIC The SDK is used only for read-only verification of resource existence and settings. Actual creation/update/deletion uses Terraform.
# MAGIC
# MAGIC If the SDK is not available, install the IFBI-approved version in a separate notebook cell using the approved package mirror, e.g. `%pip install databricks-sdk`, restart Python if requested, and rerun from Step 2. Do not install dependencies from an unapproved source.

# COMMAND ----------

try:
    from databricks.sdk import WorkspaceClient
except ImportError:
    raise RuntimeError("Databricks SDK missing. Install the approved databricks-sdk package as described above, then restart and rerun.") from None

if tf_env.get("DATABRICKS_HOST") and tf_env["DATABRICKS_HOST"].rstrip("/") != DEV_HOST:
    raise RuntimeError("Existing authentication targets a different workspace; configure the authorized DEV identity first.")
tf_env["DATABRICKS_HOST"] = DEV_HOST

sdk_args = {"host":DEV_HOST}
secrets_to_redact = []
if AUTH_MODE == "environment":
    if AUTH_PROFILE:
        tf_env["DATABRICKS_CONFIG_PROFILE"] = AUTH_PROFILE
        sdk_args["profile"] = AUTH_PROFILE
    elif not (tf_env.get("DATABRICKS_CONFIG_PROFILE") or tf_env.get("DATABRICKS_TOKEN")
              or (tf_env.get("DATABRICKS_CLIENT_ID") and tf_env.get("DATABRICKS_CLIENT_SECRET"))
              or tf_env.get("DATABRICKS_AUTH_TYPE")):
        raise RuntimeError("Terraform CLI credentials are not configured. Select an approved profile, injected OAuth environment or secret-scope authentication. Notebook SDK context alone may not authenticate Terraform.")
elif AUTH_MODE in {"oauth_secret","pat_secret"}:
    # Remove conflicting inherited Databricks auth fields; use one approved explicit method.
    for k in list(tf_env):
        if k.startswith("DATABRICKS_") and k != "DATABRICKS_HOST":
            tf_env.pop(k)
    if "dbutils" not in globals():
        raise RuntimeError("Secret-scope mode requires Databricks Python notebook compute; use environment/profile on VDI.")
    assert SECRET_SCOPE, "Enter the approved DEV secret scope."
    if AUTH_MODE == "oauth_secret":
        assert CLIENT_ID_SECRET_KEY and CLIENT_SECRET_KEY, "Enter approved secret key names (not values)."
        client_id = dbutils.secrets.get(SECRET_SCOPE,CLIENT_ID_SECRET_KEY)
        client_secret = dbutils.secrets.get(SECRET_SCOPE,CLIENT_SECRET_KEY)
        tf_env.update(DATABRICKS_CLIENT_ID=client_id,DATABRICKS_CLIENT_SECRET=client_secret,DATABRICKS_AUTH_TYPE="oauth-m2m")
        sdk_args.update(client_id=client_id,client_secret=client_secret,auth_type="oauth-m2m")
    else:
        assert TOKEN_SECRET_KEY, "Enter approved PAT secret key name, not token."
        token = dbutils.secrets.get(SECRET_SCOPE,TOKEN_SECRET_KEY)
        tf_env.update(DATABRICKS_TOKEN=token,DATABRICKS_AUTH_TYPE="pat")
        sdk_args.update(token=token,auth_type="pat")
else:
    raise RuntimeError("Choose environment, oauth_secret or pat_secret.")
secrets_to_redact = [v for k,v in tf_env.items() if ("SECRET" in k or "TOKEN" in k or "PASSWORD" in k or "AWS_ACCESS_KEY" in k) and v]

try:
    ws = WorkspaceClient(**sdk_args)
    assert str(ws.get_workspace_id()) == str(DEV_WORKSPACE_ID), "Authenticated workspace ID does not match approved DEV."
    existing_warehouses = list(ws.warehouses.list())  # authorized read-only inventory
except Exception as ex:
    raise RuntimeError("DEV authentication or warehouse-list permission failed. "
                       "Check host, workspace ID, approved credential/profile and DEV permissions. "
                       + redact(str(ex))[:600]) from None
print("PASS: connected to approved DEV workspace:", DEV_WORKSPACE_ID)
print("Accessible warehouses:", len(existing_warehouses))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Prepare the isolated Terraform project and initialize the provider
# MAGIC
# MAGIC Show the team the generated main.tf. Notice that it contains the Databricks provider and one call to the existing sql_warehouses module. We pass inputs through a separate JSON variables file.
# MAGIC
# MAGIC The private demo project has its own state, and never calls the full IFBI environment deployment root. Our standard shared environment continues to use its own reviewed state and pipeline.

# COMMAND ----------

if STATE_DIRECTORY:
    parent = Path(STATE_DIRECTORY).expanduser().resolve()
    assert PERSISTENT_STATE_APPROVED, "Confirm this private persistent directory is approved for demo state."
    assert parent != FRAMEWORK_ROOT.resolve() and FRAMEWORK_ROOT.resolve() not in parent.parents and parent not in FRAMEWORK_ROOT.resolve().parents, (
        "Do not use the real framework checkout or deployment state directory.")
    assert parent.is_dir(), "Use an existing private approved persistent state parent directory."
    assert os.access(parent,os.R_OK|os.W_OK|os.X_OK), "State parent directory is not accessible."
    DEMO_DIR = parent / DEMO_NAME
    if DEMO_DIR.exists():
        assert (DEMO_DIR / "demo_identity.json").is_file(), "Existing unrelated directory; choose another demo name."
    else:
        DEMO_DIR.mkdir(mode=0o700)
    assert not DEMO_DIR.is_symlink(), "Do not use a symlink for state."
    live_allowed = True
else:
    DEMO_DIR = Path(tempfile.mkdtemp(prefix="ifbi-tf-plan-only-"))
    live_allowed = False
    print("PLAN-ONLY MODE (no persistent state directory configured).")
# Use the dedicated directory only. Never inspect/write the existing framework state.
try:
    os.chmod(DEMO_DIR,0o700)
except OSError:
    raise RuntimeError("Could not secure demo state directory; use an approved private local filesystem.")
identity = {"workspace_id":str(DEV_WORKSPACE_ID),"host":DEV_HOST,"name":DEMO_NAME}
identity_file = DEMO_DIR / "demo_identity.json"
if identity_file.exists():
    assert json.loads(identity_file.read_text()) == identity, "Existing state belongs to a different target."
else:
    identity_file.write_text(json.dumps(identity))
copy_module("tagging",DEMO_DIR/"modules/tagging")
copy_module("sql_warehouses",DEMO_DIR/"modules/sql_warehouses")

# The earlier IFBI platform framework did not declare the child provider source.
# Preserve every source file; add only a provider-source shim to the isolated copy.
# This avoids Terraform inferring the nonexistent hashicorp/databricks provider.
warehouse_module_dir=DEMO_DIR/"modules/sql_warehouses"
warehouse_source="\n".join(f.read_text() for f in sorted(warehouse_module_dir.glob("*.tf")) if f.name!="demo_provider_source.tf")
provider_shim=warehouse_module_dir/"demo_provider_source.tf"
if 'databricks/databricks' not in warehouse_source:
    assert "required_providers" not in warehouse_source, "Unexpected provider declaration; review the existing module."
    provider_shim.write_text('terraform {\n  required_providers {\n    databricks = { source = "databricks/databricks" }\n  }\n}\n')
    print("Older module detected: added provider-source declaration only to the isolated demo copy.")
else:
    provider_shim.unlink(missing_ok=True)

main_tf = """
terraform {
  required_version = ">= 1.10.0"
  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = PROVIDER_VERSION_PLACEHOLDER
    }
  }
}
provider "databricks" {
  host = var.databricks_host
}
variable "databricks_host" { type = string }
variable "warehouse_name" { type = string }
variable "base_tags" { type = map(string) }
variable "resource_tags" { type = map(string) }

module "sql_warehouses" {
  source    = "./modules/sql_warehouses"
  base_tags = var.base_tags
  warehouses = {
    demo = {
      name           = var.warehouse_name
      size           = "X-Small"
      warehouse_type = "PRO"
      min_clusters   = 1
      max_clusters   = 1
      auto_stop_mins = 10
      tags           = var.resource_tags
    }
  }
}
output "warehouse_id" {
  value = module.sql_warehouses.warehouse_ids["demo"]
}
""".replace("PROVIDER_VERSION_PLACEHOLDER",json.dumps(PROVIDER_VERSION)).strip()+"\n"
(DEMO_DIR/"main.tf").write_text(main_tf)

def set_project(project):
    inputs = {"databricks_host":DEV_HOST,"warehouse_name":DEMO_NAME,
              "base_tags":BASE_TAGS,"resource_tags":{**RESOURCE_TAGS,"Project":project}}
    (DEMO_DIR/"demo.auto.tfvars.json").write_text(json.dumps(inputs,indent=2))

set_project(PROJECT)
print("\n---- main.tf (module caller) ----")
print(main_tf)
print("Private isolated demo root:",DEMO_DIR)
tf(DEMO_DIR,"init","-input=false","-no-color")
tf(DEMO_DIR,"validate","-no-color")

# Provider status fields (e.g. health/connection metadata) can be recomputed.
# Only use read-only computed attributes declared by the actually initialized provider;
# tags and all configurable attributes remain guarded.
provider_schema=json.loads(tf(DEMO_DIR,"providers","schema","-json",show=False).stdout)
warehouse_schema=provider_schema["provider_schemas"]["registry.terraform.io/databricks/databricks"]["resource_schemas"]["databricks_sql_endpoint"]["block"]
COMPUTED_ONLY={k for k,v in warehouse_schema.get("attributes",{}).items()
               if v.get("computed") and not v.get("optional") and not v.get("required")}

# COMMAND ----------
# MAGIC %md
# MAGIC # EXAMPLE 1 — Create a live DEV Pro SQL warehouse
# MAGIC
# MAGIC We are using the existing framework's warehouse module which calls the tagging module.
# MAGIC
# MAGIC The resource must be new, dedicated and approved. Expected: X-Small PRO, serverless disabled, min=1, max=1, auto-stop=10, centrally approved tags.
# MAGIC
# MAGIC Plan before apply. Terraform may create an internal terraform_data object for tagging validation as well as the actual warehouse. That internal object is stored in state and does not provision a separate cloud resource.

# COMMAND ----------

WAREHOUSE_ADDR = 'module.sql_warehouses.databricks_sql_endpoint.this["demo"]'
TAG_ADDR = 'module.sql_warehouses.module.tagging["demo"].terraform_data.validate'
EXPECTED_ADDRESSES = {WAREHOUSE_ADDR,TAG_ADDR}
SETTINGS = {"name":DEMO_NAME,"warehouse_type":"PRO","cluster_size":"X-Small",
            "min_num_clusters":1,"max_num_clusters":1,"auto_stop_mins":10,
            "enable_serverless_compute":False}

def state_list():
    p= tf(DEMO_DIR,"state","list",allowed=(0,1),show=False)
    if p.returncode != 0:
        if "No state file was found" in (p.stderr+p.stdout):
            return set()
        raise RuntimeError("Terraform could not read the isolated state. Stop and investigate: "+redact(p.stderr or p.stdout)[-1000:])
    addresses=set(p.stdout.splitlines())
    assert addresses <= EXPECTED_ADDRESSES,"Unexpected resources in state. Do not apply."
    return addresses

def extract_tags(response):
    tags=response.get("tags") or []
    if isinstance(tags,dict): tags=[tags]
    return {tag["key"]:tag["value"] for group in tags for tag in (group.get("custom_tags") or [])}

def read_saved_plan(path):
    # The JSON contains raw state attributes; do not display it.
    return json.loads(tf(DEMO_DIR,"show","-json",path,show=False).stdout)

def plan_changes(plan):
    # Allow only status/metadata changes for computed-only fields, never drift of
    # declared tags, sizing, identity or other settings.
    for item in plan.get("resource_drift",[]):
        ch=item["change"]; old=ch.get("before") or {}; new=ch.get("after") or {}
        diff={k for k in set(old)|set(new) if old.get(k)!=new.get(k)}
        assert item["address"]==WAREHOUSE_ADDR and ch["actions"]==["update"] and diff <= (COMPUTED_ONLY-{"id"}), (
            "Configuration drift detected; review before continuing.")
    changes={r["address"]:r["change"] for r in plan.get("resource_changes",[])}
    assert set(changes)<=EXPECTED_ADDRESSES,"Plan contains an unexpected resource."
    return changes

def show_plan(changes):
    print("----- Reviewed plan actions -----")
    for addr,change in changes.items(): print(addr,":",", ".join(change["actions"]))

def config_hash():
    files=[DEMO_DIR/"main.tf",DEMO_DIR/"demo.auto.tfvars.json",DEMO_DIR/".terraform.lock.hcl"]
    files+=sorted((DEMO_DIR/"modules").rglob("*.tf"))+sorted((DEMO_DIR/"modules").rglob("*.tf.json"))
    return hashlib.sha256(json.dumps([(str(p.relative_to(DEMO_DIR)),file_sha(p)) for p in files if p.is_file()]).encode()).hexdigest()

def save_plan(kind,extra=()):
    planfile=DEMO_DIR/(kind.lower()+".tfplan")
    p=tf(DEMO_DIR,"plan","-input=false","-no-color","-lock-timeout=60s","-detailed-exitcode",
         *extra,"-out="+str(planfile),allowed=(0,2),show=False)
    changes=plan_changes(read_saved_plan(planfile))
    show_plan(changes)
    return {"kind":kind,"path":planfile,"hash":file_sha(planfile),"config_hash":config_hash(),"changes":changes,"exit":p.returncode}

def assert_create(changes):
    assert set(changes)==EXPECTED_ADDRESSES,"Creation plan must contain exactly the demo warehouse and its tag validator."
    assert all(ch["actions"]==["create"] for ch in changes.values()),"Create plan must only create new dedicated resources."
    after=changes[WAREHOUSE_ADDR]["after"]
    assert all(after.get(k)==v for k,v in SETTINGS.items()),"Planned warehouse settings differ from the approved demo."
    assert extract_tags(after)==merged_tags(PROJECT),"Planned tags differ from the approved demo."

create_plan=None
if state_list():
    print("Demo already has Terraform state. Do not create a duplicate; continue to verification.")
else:
    assert not any(w.name==DEMO_NAME for w in ws.warehouses.list()),"A warehouse with this name already exists outside demo state. Choose a new approved name."
    set_project(PROJECT)
    create_plan=save_plan("CREATE")
    assert_create(create_plan["changes"])
    print("Expected warehouse settings:",SETTINGS)
    print("Expected tags:",merged_tags(PROJECT))
    print("PASS: one dedicated warehouse creation, no update/replacement/deletion.")
    print("If only presenting a plan, stop here. For actual creation, review and run the next cell.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Apply Example 1
# MAGIC
# MAGIC The plan above has not created anything. The next cell applies that exact reviewed plan only when both an explicit switch and approved change reference are provided.
# MAGIC
# MAGIC Run the plan and apply using the same isolated project and state. After applying, show the corresponding warehouse in Databricks UI.

# COMMAND ----------

APPROVE_CREATE = False  # change to True only after approval
CREATE_CHANGE_REFERENCE = ""  # approved change reference, not a credential

def apply_plan(saved,approved,change_reference):
    if not approved:
        print("SKIPPED: approval switch is False. No change was applied.")
        return False
    assert live_allowed,"Live apply requires an approved persistent state location in Step 4. Plan-only mode cannot mutate resources."
    assert change_reference.strip(),"Enter the approved change reference."
    assert saved,"A matching saved plan is required. Rerun and review its plan cell."
    assert str(ws.get_workspace_id())==str(DEV_WORKSPACE_ID),"Workspace changed."
    assert file_sha(saved["path"])==saved["hash"] and config_hash()==saved["config_hash"],"Plan/configuration changed; replan and review."
    if saved["kind"]=="CREATE":
        assert not state_list(),"State is no longer empty; review the existing resource."
        assert not any(w.name==DEMO_NAME for w in ws.warehouses.list()),"Warehouse name is already in use."
        assert_create(plan_changes(read_saved_plan(saved["path"])))
    else:
        # Tag/rollback/cleanup supply their specific validations in their apply cells.
        assert saved["kind"] in {"RETAG","ROLLBACK","CLEANUP"}
    tf(DEMO_DIR,"apply","-input=false","-no-color","-lock-timeout=60s",str(saved["path"]),show=False)
    print("PASS: reviewed",saved["kind"],"plan applied. Change reference:",change_reference)
    return True

applied_create=apply_plan(create_plan,APPROVE_CREATE,CREATE_CHANGE_REFERENCE)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Verify the actual warehouse and explain state
# MAGIC
# MAGIC State maps the Terraform resource address to the real Databricks ID and known attributes. Git contains desired configuration; Terraform state tracks managed resources. State does NOT store the underlying business tables, rows, or query data.
# MAGIC
# MAGIC Show the warehouse ID from Terraform's output, the actual Databricks API result, and a new plan (expected no changes). We display a sanitized subset rather than the raw state file, because state may contain sensitive information.

# COMMAND ----------

def warehouse_id():
    addresses=state_list()
    if WAREHOUSE_ADDR not in addresses:
        return None
    assert addresses==EXPECTED_ADDRESSES,"Partial/unexpected demo state. Ask the platform operator to reconcile."
    return tf(DEMO_DIR,"output","-raw","warehouse_id",show=False).stdout.strip()

def verify_live(project,check_no_change=True,expected_id=None):
    wid=warehouse_id()
    if not wid:
        print("NO LIVE EVIDENCE: no warehouse in this demo's Terraform state. Apply Example 1 first.")
        return None
    if expected_id:
        assert wid==expected_id,"Warehouse identity changed unexpectedly."
    actual=ws.warehouses.get(wid).as_dict()
    assert actual.get("id")==wid and actual.get("name")==DEMO_NAME,"Actual warehouse identity does not match the demo."
    actual_tags=extract_tags(actual)
    print("Real DEV warehouse ID:",wid)
    print("Terraform addresses:", sorted(state_list()))
    checks=[]
    for k,v in SETTINGS.items():
        checks.append((k,v,actual.get(k)))
    for k,v in sorted(merged_tags(project).items()):
        checks.append(("tag."+k,v,actual_tags.get(k)))
    print(f'{"Check":24} {"Expected":26} {"Actual":26} Result')
    for key,expected,observed in checks:
        print(f'{key:24} {str(expected):26} {str(observed):26} '+("PASS" if expected==observed else "MISMATCH"))
    assert all(x[1]==x[2] for x in checks),"Actual settings or tags do not match; investigate."
    if check_no_change:
        p=tf(DEMO_DIR,"plan","-input=false","-no-color","-lock-timeout=60s","-detailed-exitcode",allowed=(0,2),show=False)
        assert p.returncode==0,"Unexpected configuration difference; do not automatically apply."
        print("PASS: repeat plan reports no changes (idempotency).")
    return wid

DEMO_WAREHOUSE_ID=verify_live(PROJECT)

# COMMAND ----------
# MAGIC %md
# MAGIC # EXAMPLE 2 — Tagging: validate, update and roll back
# MAGIC
# MAGIC Tags attribute consumption to teams, applications, projects and cost centers. Our reusable module merges base tags with resource tags and prevents reserved or invalid values. The later module also prevents resource inputs overriding Env and ManagedBy.
# MAGIC
# MAGIC First run the genuine tagging module in isolation with a valid input and a deliberately invalid reserved tag. This does not deploy anything. Then retag the actual warehouse from Example 1 through the same Terraform module and verify its real ID and tags.
# MAGIC
# MAGIC If DEV authentication or warehouse permissions are blocked, you can jump directly to the following local tagging-test cell after Steps 2 and 3. It does not require Databricks credentials or a provider download.

# COMMAND ----------

tag_test_dir=Path(tempfile.mkdtemp(prefix="ifbi-tag-test-"))
copy_module("tagging",tag_test_dir)

# Test with illustrative values only; these are NOT used in live DEV.
test_base={"Env":"dev","Team":"EDW","ManagedBy":"dataops-toolkit"}
test_env={k:v for k,v in tf_env.items() if not k.startswith(("DATABRICKS_","AWS_"))}
tf(tag_test_dir,"init","-backend=false","-input=false","-no-color",env=test_env)
tf(tag_test_dir,"validate","-no-color",env=test_env)

def tag_test(label,extra,valid,expected_error=""):
    varfile=tag_test_dir/"test.tfvars.json"
    varfile.write_text(json.dumps({"base_tags":test_base,"extra_tags":extra}))
    p=tf(tag_test_dir,"plan","-input=false","-refresh=false","-no-color","-var-file="+str(varfile),
         allowed=(0,1),show=False,env=test_env)
    passed=p.returncode==0 if valid else (p.returncode==1 and expected_error in p.stderr+p.stdout)
    print(("PASS" if passed else "FAIL"),":",label)
    if not passed:
        print(redact(p.stderr or p.stdout)[-2000:])
        raise RuntimeError("Tag test did not produce the expected outcome.")

tag_test("Valid base + cost-center tag accepted",{"CostCenter":"DEMO001","Project":"poc"},True)
tag_test("Reserved Name tag rejected",{"Name":"illegal"},False,"Invalid, blank or Databricks-reserved tag")
if "Managed Env and ManagedBy tags cannot be overridden" in (tag_test_dir/"main.tf").read_text():
    tag_test("Protected Env cannot be overridden",{"Env":"prod"},False,"Managed Env and ManagedBy tags cannot be overridden")
else:
    print("Loaded older tagging module does not contain the protected Env override precondition.")
print("Tag test complete: no live changes.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Live tagging change — the same warehouse, no new resource
# MAGIC
# MAGIC Enter a second approved NEW_PROJECT in Step 4. We modify only Project, preserving Env, Team, ManagedBy, CostCenter, Application and all other tags/settings.
# MAGIC
# MAGIC The next plan must use an in-place warehouse update, never delete or replace it. We show the old and new tag maps and the same warehouse ID.

# COMMAND ----------

def validate_tag_plan(saved,old_project,new_project):
    changes=saved["changes"]
    assert set(changes)==EXPECTED_ADDRESSES,"Unexpected resources in tag plan."
    assert changes[TAG_ADDR]["actions"] in (["update"],["no-op"]),"Unexpected internal tagging object action."
    change=changes[WAREHOUSE_ADDR]
    assert change["actions"]==["update"],"Retag must update in place. Replacement/deletion blocked."
    before,after=change["before"],change["after"]
    wid=warehouse_id()
    assert before.get("id")==wid,"Plan must reference the exact existing warehouse ID."
    assert after.get("id")==wid or (after.get("id") is None and change.get("after_unknown",{}).get("id") is True), (
        "Plan indicates a different warehouse ID.")
    assert extract_tags(before)==merged_tags(old_project) and extract_tags(after)==merged_tags(new_project),"Unexpected tag change."
    assert all(before.get(k)==after.get(k)==v for k,v in SETTINGS.items()),"Non-tag settings would change."
    unexpected={k for k in set(before)|set(after)
                if k!="tags" and before.get(k)!=after.get(k) and k not in COMPUTED_ONLY}
    assert not unexpected,"Other configurable attributes would change: "+str(sorted(unexpected))

def prepare_retag(kind,old_project,new_project):
    wid=warehouse_id()
    if not wid:
        print("SKIPPED: no created demo warehouse. Local tag tests above are still valid.")
        return None
    if not NEW_PROJECT:
        print("SKIPPED: configure the second approved NEW_PROJECT in Step 4.")
        return None
    observed=ws.warehouses.get(wid).as_dict()
    assert observed.get("name")==DEMO_NAME and observed.get("id")==wid
    assert all(observed.get(k)==v for k,v in SETTINGS.items()),"Live configuration no longer matches the approved demo."
    tags=extract_tags(observed)
    if tags==merged_tags(new_project):
        set_project(new_project)
        print("NO CHANGE: tag already equals",new_project)
        return None
    assert tags==merged_tags(old_project),"Current live tags do not match the approved baseline; stop."
    set_project(new_project)
    saved=save_plan(kind)
    saved["warehouse_id"]=wid
    validate_tag_plan(saved,old_project,new_project)
    print("Same real warehouse ID:",wid)
    print("Before: Project =",old_project)
    print("After:  Project =",new_project)
    print("PASS: only the Project tag changes. No warehouse replacement.")
    return saved

retag_plan=prepare_retag("RETAG",PROJECT,NEW_PROJECT)

# COMMAND ----------

APPROVE_RETAG=False
RETAG_CHANGE_REFERENCE=""

if APPROVE_RETAG:
    assert retag_plan is not None,"Prepare/review the tag update plan first."
    assert extract_tags(ws.warehouses.get(warehouse_id()).as_dict())==merged_tags(PROJECT),"Live tags changed; replan."
    validate_tag_plan(retag_plan,PROJECT,NEW_PROJECT)
if apply_plan(retag_plan,APPROVE_RETAG,RETAG_CHANGE_REFERENCE):
    verify_live(NEW_PROJECT,expected_id=retag_plan["warehouse_id"])

# COMMAND ----------
# MAGIC %md
# MAGIC ### Rollback — restore the original configuration
# MAGIC
# MAGIC To roll back, we restore the original desired Project tag, generate a new plan against current Terraform state, review, apply and verify. In the enterprise flow this is a Git revert or corrective PR. We do not restore an older state file as an infrastructure rollback.
# MAGIC
# MAGIC The same warehouse ID must remain intact.

# COMMAND ----------

rollback_plan=prepare_retag("ROLLBACK",NEW_PROJECT,PROJECT)

# COMMAND ----------

APPROVE_ROLLBACK=False
ROLLBACK_CHANGE_REFERENCE=""

if APPROVE_ROLLBACK:
    assert rollback_plan is not None,"Prepare/review the rollback plan first."
    assert extract_tags(ws.warehouses.get(warehouse_id()).as_dict())==merged_tags(NEW_PROJECT),"Live tags changed; replan."
    validate_tag_plan(rollback_plan,NEW_PROJECT,PROJECT)
if apply_plan(rollback_plan,APPROVE_ROLLBACK,ROLLBACK_CHANGE_REFERENCE):
    verify_live(PROJECT,expected_id=rollback_plan["warehouse_id"])

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Cleanup the isolated DEV demonstration
# MAGIC
# MAGIC The resource may incur costs. When the presentation is complete, with separate approval, plan destruction of **only** the dedicated demo warehouse and its internal tagging state. Never run destroy on the original framework root or any shared environment.
# MAGIC
# MAGIC Confirm with the owner that no workload uses the demo warehouse before applying cleanup.

# COMMAND ----------

cleanup_plan=None
wid=warehouse_id()
if wid:
    assert ws.warehouses.get(wid).name==DEMO_NAME,"Incorrect demo resource identity."
    cleanup_plan=save_plan("CLEANUP",extra=("-destroy",))
    ch=cleanup_plan["changes"]
    assert set(ch)==EXPECTED_ADDRESSES and all(c["actions"]==["delete"] for c in ch.values()),"Unexpected cleanup plan."
    assert ch[WAREHOUSE_ADDR]["before"]["id"]==wid and ch[WAREHOUSE_ADDR]["before"]["name"]==DEMO_NAME,"Cleanup is not scoped to the approved demo warehouse."
    print("Cleanup will remove only:",DEMO_NAME,"ID:",wid)
else:
    print("SKIPPED: no demo warehouse exists in this Terraform state.")

# COMMAND ----------

APPROVE_CLEANUP=False
CLEANUP_CHANGE_REFERENCE=""
if APPROVE_CLEANUP:
    assert cleanup_plan and ws.warehouses.get(warehouse_id()).name==DEMO_NAME,"Review a fresh scoped cleanup plan."
    ch=plan_changes(read_saved_plan(cleanup_plan["path"]))
    assert set(ch)==EXPECTED_ADDRESSES and all(c["actions"]==["delete"] for c in ch.values())
    assert ch[WAREHOUSE_ADDR]["before"]["id"]==warehouse_id()
if apply_plan(cleanup_plan,APPROVE_CLEANUP,CLEANUP_CHANGE_REFERENCE):
    assert not state_list(),"Resources remain in the demo state; investigate."
    print("PASS: isolated demo has no managed resources. Confirm removal in DEV SQL Warehouses UI.")
    print("Keep the private demo state/audit evidence according to IFBI policy.")
    # Clear approval switches after action. Do not share raw plan or state files.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Closing explanation for the team
# MAGIC
# MAGIC - We installed Terraform and prepared the provider and existing modules.
# MAGIC - Example 1: Terraform created a DEV resource from a reusable module, stored its resource identity in state, and verified its configuration.
# MAGIC - Example 2: The same tagging module rejected invalid input; an approved tag-only plan changed Project on the same warehouse and a rollback restored it.
# MAGIC - A fresh Terraform plan showed no unexpected differences. The demo was isolated and an approved cleanup removed only the demo resource.
# MAGIC
# MAGIC **Only claim outcomes you actually observed.** If authentication, provider initialization or approval prevented a live apply, show the available plan/test results and state that live verification is pending. No fabricated outputs are included.
# MAGIC
# MAGIC ### Troubleshooting
# MAGIC | Error | What to check |
# MAGIC |---|---|
# MAGIC | Python or subprocess not supported | Attach approved Python compute, or run on approved VDI/CI. SQL warehouse cannot run Terraform. |
# MAGIC | Terraform download blocked | Use approved executable or ZIP/checksum. |
# MAGIC | Module folder not found | Correct FRAMEWORK_ROOT to your existing checkout. |
# MAGIC | Provider init blocked | Use IFBI-approved Terraform registry/mirror configuration; do not bypass network controls. |
# MAGIC | Authentication denied | Confirm DEV workspace and authorized profile/secret scope. No credentials in notebook source. |
# MAGIC | No approved persistent state location | Continue plan-only; obtain approved private demo state storage for actual apply. |
# MAGIC | Permission denied | Ask authorized platform operator to execute approved change. |
# MAGIC | Plan reports other changes/replacement | Stop. Review provider behavior, ownership and module configuration. |
# MAGIC
# MAGIC References: [Terraform official release](https://releases.hashicorp.com/terraform/1.10.5/) · [Terraform state](https://developer.hashicorp.com/terraform/language/state) · [Terraform plan](https://developer.hashicorp.com/terraform/cli/commands/plan) · [Databricks Terraform provider](https://docs.databricks.com/aws/en/dev-tools/terraform/) · [Databricks notebook compute](https://docs.databricks.com/aws/en/notebooks/notebook-compute)
