transformation_ncc.v1.py is the ONE-TIME SEED of version 1 of the ncc transformation code.
It is not part of any image (sources/ncc/Dockerfile copies sources/ncc/*.py only) and nothing imports it.
The source of truth is the table VPDB_ADM.prism_transform_code, edited and approved in the GUI (Sources -> ncc -> Transformation code).

Load it once:   python gui/manage.py seed-transform ncc sources/ncc/seed/transformation_ncc.v1.py
After that this folder can be deleted from the repository.
