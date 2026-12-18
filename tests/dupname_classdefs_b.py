from crawlos import CRAWLOS, CRAWLOSConfiguredInstance


@CRAWLOS.crawlos_class()
class CRAWLOSTestRegDup(CRAWLOSConfiguredInstance):
    """CRAWLOSTestRegDup duplicates the name of a class defined dupname_classdefs_a.py"""

    def __init__(self, instance_name: str) -> None:
        super().__init__(instance_name)
