"""
Conversion of values read from the Entity Data Model (EDM) to MuPIF objects, for workflow inputs
mapped to the EDM by ``EDMPath`` (see :func:`mupifDB.workflowmanager.mapInput`).

*edm_data* is the value as returned by the EDM API (``GET /api/EDM/...?path=...``): a dictionary
with ``value`` and, for quantities, ``unit`` (the unit of the EDM schema), plus the ``implicit``
keys of the schema attribute, if any.
"""
import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__))+"/..")
sys.path.append(os.path.dirname(os.path.abspath(__file__))+"/.")
import mupif


def getEDMPropertyInstance(edm_data, data_id, value_type, unit=None) -> mupif.ConstantProperty:
    """
    Make a property from an EDM quantity, in the unit *unit* (the ``Units`` of the workflow input).

    The EDM stores values in the unit of its schema (e.g. mm); a model declaring its input in m
    used to receive 2500 mm. Without *unit*, the unit of the schema is kept.

    :param dict edm_data: ``{"value": ..., "unit": ...}``
    :param str data_id: name of the :obj:`mupif.DataID` of the property (e.g. ``PID_Length``)
    :param str value_type: ``Scalar``, ``Vector`` or ``Tensor``
    :param str unit: the unit to convert to; ``None`` or ``''``: keep the unit of the schema
    :return: the property (without time); ``None`` for another *value_type*
    :raises ValueError: for array value types (``ScalarArray``, ``VectorArray``, ``TensorArray``),
        which are not supported; if the unit of the schema cannot be converted to *unit* (another
        dimension)
    """
    obj = None
    targetUnit = unit
    if value_type in ['Scalar', 'Vector', 'Tensor']:
        value = edm_data.get('value', None)
        unit = edm_data.get('unit', '')
        obj = mupif.ConstantProperty.from_db_dict({
            "Value": value,
            "DataID": data_id,
            "ValueType": value_type,
            "Unit": unit,
            "Time": None
        })
        obj = _inUnit(obj, targetUnit)
    elif  value_type in ['ScalarArray', 'VectorArray', 'TensorArray']:
        raise ValueError('Handling of Onto input Property of ValueType %s is not implemented' % value_type)
    return obj


def _inUnit(prop, unit):
    """
    The property *prop* in the unit *unit* (``None`` or ``''``: *prop* unchanged).

    :raises ValueError: the unit of *prop* cannot be converted to *unit*, naming both
    """
    if not unit:
        return prop
    try:
        return prop.inUnitsOf(mupif.U[unit])
    except Exception as e:
        raise ValueError(f'The value from the twin, in "{prop.getUnit().to_string()}", cannot be converted to the unit "{unit}" of the input: {e}') from None


def getEDMStringInstance(edm_data, data_id, value_type) -> mupif.String:
    """
    Make a string from an EDM ``str`` value.

    :param dict edm_data: ``{"value": ...}``
    :param str data_id: name of the :obj:`mupif.DataID` of the string
    :param str value_type: value type of the string (from the workflow input)
    :return: the string
    """
    value = edm_data.get('value', None)
    unit = edm_data.get('unit', '')
    obj = mupif.String.from_db_dict({
        "Value": value,
        "DataID": data_id,
        "ValueType": value_type
    })
    return obj


def getEDMTemporalPropertyInstance(edm_data, data_id, value_type) -> mupif.TemporalProperty:
    """
    Make a temporal property from an EDM value, as stored by a workflow output of that type.

    *edm_data* must be the complete dictionary written by
    ``TemporalProperty.to_db_dict(dialect='edm')`` (``ClassName``, ``DataID``, ``ValueType``,
    ``value``, ``unit``, ``Times``), i.e. the EDM attribute should have ``dtype: object``: a
    quantity attribute stores only ``value`` and ``unit``.

    :param dict edm_data: the stored dictionary
    :param str data_id: not used (the ``DataID`` of *edm_data* is used)
    :param str value_type: not used (the ``ValueType`` of *edm_data* is used)
    :return: the temporal property
    """
    obj = mupif.DbDictable.from_db_dict(edm_data, dialect='edm')
    return obj


def getEDMPyroFileInstance(edm_data, data_id, value_type) -> mupif.PyroFile:
    """
    Make a MuPIF object from an EDM dictionary carrying its ``ClassName`` (generic conversion).

    Not used for ``mupif.PyroFile`` inputs: these are stored as ``{"FileID": ...}`` (no
    ``ClassName``) and :func:`mupifDB.workflowmanager.mapInput` downloads the file instead.

    :param dict edm_data: dictionary with ``ClassName`` and the data of the object
    :param str data_id: not used
    :param str value_type: not used
    """

    obj = mupif.DbDictable.from_db_dict(edm_data, dialect='edm')
    return obj
