import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / "PackageTrack"

# Load the provider package without importing the Red cog itself.
if "pt_providers_root" not in sys.modules:
    package = types.ModuleType("pt_providers_root")
    package.__path__ = [str(ROOT)]
    sys.modules["pt_providers_root"] = package
