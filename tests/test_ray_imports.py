import subprocess
import sys


def test_lightweight_ray_models_do_not_import_ray():
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; "
            "from docling_jobkit.orchestrators.ray.models import TenantSnapshot; "
            "assert 'ray' not in sys.modules",
        ],
        check=True,
    )
