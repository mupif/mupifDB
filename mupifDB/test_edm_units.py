"""
Inputs read from the twin arrive in the unit the workflow declares (``Units`` of the input): the twin stores values in the
unit of its schema, e.g. mm, while the model may expect m.
"""
import types

import pytest


def test_property_converted_to_declared_unit():
    'A value of 2500 mm read by an input declared in m arrives as 2.5 m (it used to arrive as 2500 mm).'
    import mupif
    from mupifDB import edm
    p = edm.getEDMPropertyInstance(edm_data={'value': 2500, 'unit': 'mm'}, data_id='PID_Length', value_type='Scalar', unit='m')
    assert (p.getValue(), p.getUnit()) == (2.5, mupif.U.m)
    # degC (an alias of deg_C in mupif) and temperature conversion
    t = edm.getEDMPropertyInstance(edm_data={'value': 20, 'unit': 'deg_C'}, data_id='PID_Temperature', value_type='Scalar', unit='K')
    assert abs(t.getValue() - 293.15) < 1e-12
    # no declared unit: the unit of the schema is kept
    for unit in ('', None):
        p = edm.getEDMPropertyInstance(edm_data={'value': 2500, 'unit': 'mm'}, data_id='PID_Length', value_type='Scalar', unit=unit)
        assert (p.getValue(), p.getUnit()) == (2500, mupif.U.mm)


def test_incompatible_unit_refused():
    'A unit of another dimension is refused, naming both units (the model would have computed with a mass as a length).'
    from mupifDB import edm
    with pytest.raises(ValueError, match='"mm".*"kg"'):
        edm.getEDMPropertyInstance(edm_data={'value': 2500, 'unit': 'mm'}, data_id='PID_Length', value_type='Scalar', unit='kg')


@pytest.fixture
def mapping(monkeypatch):
    'mapInput with the REST client replaced: an input root BS_in (one entity) and a list root L (two entities).'
    from mupifDB import workflowmanager, models
    c = workflowmanager.client
    values = {('in1', 'beam.length'): {'value': 2500, 'unit': 'mm'},
              ('e1', 'length'): {'value': 1000, 'unit': 'mm'}, ('e2', 'length'): {'value': 3, 'unit': 'km'}}
    monkeypatch.setattr(c, 'getEDMData', lambda db, entity, id, path: values[(id, path)])
    records = {}
    monkeypatch.setattr(c, 'getExecutionInputRecordItem', lambda eid, name, obj_id: records[name])
    M = models.EDMMapping_Model
    roots = [M(Name='BS_in', EDMEntity='BeamState', DBName='db', id='in1'), M(Name='L', EDMEntity='Beam', DBName='db', ids=['e1', 'e2'], EDMList=True)]
    got = {}
    app = types.SimpleNamespace(set=lambda obj, objectID: got.__setitem__(objectID, obj))

    def run(name, type, units, path, edmList=False):
        records[name] = models.IODataRecordItem_Model(Name=name, Type=type, Type_ID='mupif.DataID.PID_Length', ValueType='Scalar',
                                                      Units=units, ObjID=name, EDMPath=path)
        workflowmanager.mapInput(app=app, eid='E1', name=name, obj_id=name, app_obj_id=name, object_type=type, data_id='PID_Length',
                                 edm_path=path, edm_base_objects=roots, value_type='Scalar', edm_list=edmList)
        return got[name]
    return run


def test_mapInput_converts(mapping):
    'mapInput gives the workflow the value in the declared unit, also for each item of a DataList.'
    import mupif
    p = mapping('len', 'mupif.Property', 'm', 'BS_in.beam.length')
    assert (p.getValue(), p.getUnit()) == (2.5, mupif.U.m)
    lst = mapping('lens', 'mupif.DataList[mupif.Property]', 'm', 'L.length', edmList=True)
    assert [(i.getValue(), i.getUnit()) for i in lst.objs] == [(1.0, mupif.U.m), (3000.0, mupif.U.m)]
    with pytest.raises(ValueError, match='"mm".*"kg"'):
        mapping('mass', 'mupif.Property', 'kg', 'BS_in.beam.length')
