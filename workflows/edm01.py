"""
Minimal workflow mapped to the Entity Data Model (EDM), for the end-to-end test of the scheduler
(``mupifDB/test_scheduler.py``). It has no models.

It reads the length of the beam of the input state ``BS_in``; it writes twice that length as the
height of the beam into ``BS_out``, a clone of ``BS_in`` created by the execution, and the length
plus one metre into ``Beam_new``, a beam created by the execution from the data of ``createNew``.
The EDM database (*EDM_DB*) uses the example schema ``mupifDB/api/edm/dms-schema.json``.
"""
import logging

import mupif as mp

log = logging.getLogger()

#: EDM database used by the workflow
EDM_DB = 'edm_e2e'


class EDMWorkflow1(mp.workflow.Workflow):
    """Reads a beam length from the EDM and writes values derived from it back (see the module docstring)."""

    def __init__(self, metadata={}):
        """
        Initializes the workflow.

        :param dict metadata: metadata overriding the defaults of the workflow
        """
        MD = {
            'Name': 'Minimal EDM workflow',
            'ID': 'edm01',
            'Description': 'Reads a beam length from the EDM and writes values derived from it into new states',
            'Inputs': [
                {'Name': 'length', 'Type': 'mupif.Property', 'Type_ID': 'mupif.DataID.PID_Length', 'Units': 'm', 'ValueType': 'Scalar',
                 'Obj_ID': 'length', 'Required': True, 'Set_at': 'initialization', 'EDMPath': 'BS_in.beam.length'},
            ],
            'Outputs': [
                {'Name': 'height', 'Type': 'mupif.Property', 'Type_ID': 'mupif.DataID.PID_Length', 'Units': 'm', 'ValueType': 'Scalar',
                 'Obj_ID': 'height', 'EDMPath': 'BS_out.beam.height'},
                {'Name': 'newLength', 'Type': 'mupif.Property', 'Type_ID': 'mupif.DataID.PID_Length', 'Units': 'm', 'ValueType': 'Scalar',
                 'Obj_ID': 'newLength', 'EDMPath': 'Beam_new.length'},
            ],
            'Models': [],
            'EDMMapping': [
                {'Name': 'BS_in', 'EDMEntity': 'BeamState', 'DBName': EDM_DB},
                {'Name': 'BS_out', 'EDMEntity': 'BeamState', 'DBName': EDM_DB, 'createFrom': 'BS_in'},
                {'Name': 'Beam_new', 'EDMEntity': 'Beam', 'DBName': EDM_DB, 'createNew': {'density': {'value': 2400, 'unit': 'kg/m3'}}},
            ],
        }
        super().__init__(metadata=MD)
        self.updateMetadata(metadata)
        self.length = None

    def initialize(self, workdir='', metadata=None, validateMetaData=True, **kwargs):
        """Initializes the workflow (no models to allocate)."""
        super().initialize(workdir=workdir, metadata=metadata, validateMetaData=validateMetaData, **kwargs)

    def set(self, obj, objectID=''):
        """
        Set the input ``length``.

        :param obj: the length, a property with a length unit
        :param str objectID: ``length``
        """
        if objectID != 'length':
            raise mp.APIError(f'Unknown input {objectID}')
        self.length = float(obj.inUnitsOf(mp.U.m).getValue())

    def get(self, objectTypeID, time=None, objectID=''):
        """
        Get the output ``height`` (twice the length) or ``newLength`` (the length plus 1 m).

        :param objectTypeID: ``mupif.DataID.PID_Length``
        :param time: time of the output
        :param str objectID: ``height`` or ``newLength``
        :return: the output property
        """
        values = {'height': 2 * self.length, 'newLength': self.length + 1}
        if objectTypeID != mp.DataID.PID_Length or objectID not in values:
            raise mp.APIError(f'Unknown output {objectTypeID} {objectID}')
        return mp.ConstantProperty(value=values[objectID], propID=mp.DataID.PID_Length, valueType=mp.ValueType.Scalar, unit=mp.U.m, time=time)

    def solveStep(self, istep, stageID=0, runInBackground=False):
        """Nothing to solve: the outputs are computed by ``get``."""
        log.info('EDMWorkflow1.solveStep')

    def getCriticalTimeStep(self):
        """:return: 1 s"""
        return 1. * mp.U.s

    def getApplicationSignature(self):
        """:return: signature of the workflow"""
        return "EDM workflow 1.0"

    def getAPIVersion(self):
        """:return: API version"""
        return "1.0"
