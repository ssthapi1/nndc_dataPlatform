import sys

PROJECT_PARENT_PATH = "/Workspace/Users/ssthapi1@jh.edu/nndc_dataPlatform"

if PROJECT_PARENT_PATH not in sys.path:
    sys.path.insert(0, PROJECT_PARENT_PATH)

from nndc.utils.bootstrap import *