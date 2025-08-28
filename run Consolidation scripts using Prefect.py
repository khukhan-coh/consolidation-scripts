import pandas
from prefect import flow, get_run_logger
import subprocess
from pathlib import Path

@flow(log_prints=True)
def run_dls():
    file_path = Path("D:/HRIS/prefect/Prefect Consolidation/DLs.R")
    result = subprocess.run(["Rscript", str(file_path)], capture_output=True, text=True)
    print("STDOUT:\n", result.stdout)
    print("STDERR:\n", result.stderr)
    print("DLs.R has run successfully")
    return result.returncode

@flow(log_prints=True)
def run_dls_nursing():
    file_path = Path("D:/HRIS/prefect/Prefect Consolidation/DLs_Nursing.R")
    result = subprocess.run(["Rscript", str(file_path)], capture_output=True, text=True)
    print("STDOUT:\n", result.stdout)
    print("STDERR:\n", result.stderr)
    print("DLs_Nursing.R has run successfully")
    return result.returncode

@flow(log_prints=True)
def run_dl_coh_socal_everyone():
    file_path = Path("D:/HRIS/prefect/Prefect Consolidation/DL_COH_SOCAL_EVERYONE.R")
    result = subprocess.run(["Rscript", str(file_path)], capture_output=True, text=True)
    print("STDOUT:\n", result.stdout)
    print("STDERR:\n", result.stderr)
    print("DL_COH_SOCAL_EVERYONE.R has run successfully")
    return result.returncode

@flow(log_prints=True)
def run_dl_coh_socal_by_location():
    file_path = Path("D:/HRIS/prefect/Prefect Consolidation/DL-SoCal-by-Location.R")
    result = subprocess.run(["Rscript", str(file_path)], capture_output=True, text=True)
    print("STDOUT:\n", result.stdout)
    print("STDERR:\n", result.stderr)
    print("DL-SoCal-by-Location.R has run successfully")
    return result.returncode

@flow(log_prints=True)
def run_dl_socal_no_oc():
    file_path = Path("D:/HRIS/prefect/Prefect Consolidation/DL_SOCAL_NO_OC.R")
    result = subprocess.run(["Rscript", str(file_path)], capture_output=True, text=True)
    print("STDOUT:\n", result.stdout)
    print("STDERR:\n", result.stderr)
    print("DL_SOCAL_NO_OC.R has run successfully")
    return result.returncode

@flow(log_prints=True)
def run_dl_socal_people_leaders():
    file_path = Path("D:/HRIS/prefect/Prefect Consolidation/DL_SOCAL_PEOPLE_LEADERS.R")
    result = subprocess.run(["Rscript", str(file_path)], capture_output=True, text=True)
    print("STDOUT:\n", result.stdout)
    print("STDERR:\n", result.stderr)
    print("DL_SOCAL_PEOPLE_LEADERS.R has run successfully")
    return result.returncode

@flow(log_prints=True)
def run_dl_system_vp_and_above():
    file_path = Path("D:/HRIS/prefect/Prefect Consolidation/DL_SYSTEM_VP_AND_ABOVE.R")
    result = subprocess.run(["Rscript", str(file_path)], capture_output=True, text=True)
    print("STDOUT:\n", result.stdout)
    print("STDERR:\n", result.stderr)
    print("DL_SYSTEM_VP_AND_ABOVEDL_SYSTEM_VP_AND_ABOVE.R has run successfully")
    return result.returncode

@flow(log_prints=True)
def run_consolidation_scripts():
    print("Consolidation scripts run started")
    run_dls()
    run_dls_nursing()
    run_dl_coh_socal_everyone()
    run_dl_coh_socal_by_location()
    run_dl_socal_no_oc()
    run_dl_socal_people_leaders()
    run_dl_system_vp_and_above()
    print("Consolidation scripts run completed")

if __name__ == "__main__":
    run_consolidation_scripts.deploy(
        name = "Run Consolidation scripts using Prefect",
        work_pool_name = "consolidation_scripts",
        #entrypoint = "run Consolidation scripts using Prefect.py:run_consolidation_scripts"
    )
