from ..models import SlicerType
from .slic3r_json import Slic3rJsonParser


class QIDIStudioParser(Slic3rJsonParser):
    slicer_type = SlicerType.QIDISTUDIO
