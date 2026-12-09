import datetime
import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__))+"/..")
sys.path.append(os.path.dirname(os.path.abspath(__file__))+"/.")
import tempfile
import re
from ast import literal_eval
from mupifDB.api import client
import Pyro5, Pyro5.api
import mupif
import mupif.pyroutil
import logging

from mupifDB import models
from mupifDB import edm
import pydantic
from typing import Literal,Any,List


log = logging.getLogger()

daemon = None
def getDaemon():
    global daemon
    if daemon is None:
        ns = mupif.pyroutil.connectNameServer()
        daemon = mupif.pyroutil.getDaemon(ns)
    return daemon


def ObjIDIsIterable(val):
    try:
        a = val[0]
        if not isinstance(val, str):
            return True
    except:
        return False


def checkInput(eid, name, obj_id, object_type, data_id, linked_output=False, edm_path=None, edm_base_objects=[]):
    if linked_output:
        inp_record = client.getExecutionOutputRecordItem(eid, name, obj_id)
    else:
        inp_record = client.getExecutionInputRecordItem(eid, name, obj_id)

    if edm_path is not None:
        splitted = edm_path.split('.', 1)
        base_object_name = splitted[0]
        object_path = splitted[1]

        # find base object info
        info = None
        for i in edm_base_objects:
            if i.Name == base_object_name:
                info = i

        # get the desired object
        if info is not None:
            edm_data = client.getEDMData(info.DBName, info.EDMEntity, info.id, object_path)
            if edm_data is not None:
                if object_type == 'mupif.Property':
                    if edm_data.get('value', None) is not None:
                        return True
                if object_type == 'mupif.String':
                    if edm_data.get('value', None) is not None:
                        return True
                if object_type == 'mupif.PyroFile':
                    if edm_data.get('FileID', None) is not None:
                        return True
                if object_type == 'mupif.TemporalProperty':
                    if edm_data.get('value', None) is not None:
                        return True
        return False

    else:
        if inp_record is not None:
            link_eid = inp_record.Link.ExecID
            link_name = inp_record.Link.Name
            link_oid = inp_record.Link.ObjID
            if link_eid != "" and link_name != "":
                # check linked value
                return checkInput(
                    eid=link_eid,
                    name=link_name,
                    obj_id=link_oid,
                    object_type=object_type,
                    data_id=data_id,
                    linked_output=True
                )

            else:
                # check value from database record
                if object_type == 'mupif.Property':
                    # FIXME: mismatch between mupif and mupifDBs models here?
                    file_id = inp_record.Object.get('FileID',None)
                    if file_id is None:
                        # property from dict
                        try:
                            prop = mupif.ConstantProperty.from_db_dict(inp_record.Object)
                            return True
                        except:
                            return False
                    else:
                        # property from hdf5 file
                        pfile, fn = client.getBinaryFileByID(file_id)
                        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
                            full_path = tempDir + "/file.h5"
                            f = open(full_path, 'wb')
                            f.write(pfile)
                            f.close()
                            try:
                                prop = mupif.ConstantProperty.loadHdf5(full_path)
                                return True
                            except:
                                return False

                elif object_type == 'mupif.String':
                    # property from dict
                    try:
                        prop = mupif.String.from_db_dict(inp_record.Object)
                        return True
                    except:
                        return False

                elif object_type == 'mupif.HeavyStruct':
                    file_id = inp_record.Object.get('FileID', None)
                    if file_id is not None:
                        # load from hdf5 file
                        pfile, fn = client.getBinaryFileByID(file_id)
                        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
                            full_path = tempDir + "/file.h5"
                            f = open(full_path, 'wb')
                            f.write(pfile)
                            f.close()
                            try:
                                hs = mupif.HeavyStruct(h5path=full_path, mode='readonly', id=mupif.DataID[data_id])
                                return True
                            except:
                                return False
    return False


def checkInputs(eid):
    execution = client.getExecutionRecord(eid)
    workflow = client.getWorkflowRecord(execution.WorkflowID, execution.WorkflowVersion)
    if workflow is None: raise RuntimeError('XXX')
    workflow_input_templates = workflow.IOCard.Inputs
    execution_inputs = client.getIODataRecord(execution.Inputs)

    for input_template in execution_inputs.DataSet:
        name = input_template.Name
        object_type = input_template.Type
        valueType = input_template.ValueType
        data_id = input_template.TypeID
        # try to get raw PID from typeID
        match = re.search(r'\w+\Z', data_id)
        if match:
            data_id = match.group()

        objID = input_template.ObjID
        compulsory = input_template.Compulsory
        if compulsory:
            if not ObjIDIsIterable(objID):
                objID = [objID]

            for oid in objID:
                if checkInput(
                    eid=eid,
                    name=name,
                    obj_id=oid,
                    data_id=data_id,
                    object_type=object_type,
                    edm_path=input_template.EDMPath,
                    edm_base_objects=execution.EDMMapping,
                ) is False:
                    return False

    return True


def mapInput(app, eid, name, obj_id, app_obj_id, object_type, data_id, linked_output=False, edm_path=None, edm_base_objects={}, value_type=None, edm_list=False):
    if linked_output:
        inp_record = client.getExecutionOutputRecordItem(eid, name, obj_id)
    else:
        inp_record = client.getExecutionInputRecordItem(eid, name, obj_id)

    if inp_record is None:
        raise ValueError('Input record with name %s and obj_id %s not found for execution %s' % (name, obj_id, eid))

    op = inp_record.EDMPath
    if op is not None:
        # edm_path is used
        splitted = op.split('.', 1)
        base_object_name = splitted[0]
        object_path = splitted[1]

        # find base object info
        info = [i for i in edm_base_objects if i.Name == base_object_name][0]

        edm_dbname = info.DBName
        edm_entity = info.EDMEntity
        edm_id = info.id
        edm_ids = info.ids

        if object_type == 'mupif.Property':
            edm_data = client.getEDMData(edm_dbname, edm_entity, edm_id, object_path)
            obj = edm.getEDMPropertyInstance(edm_data=edm_data, data_id=data_id, value_type=value_type)
            app.set(obj, app_obj_id)

        elif object_type == 'mupif.String':
            edm_data = client.getEDMData(edm_dbname, edm_entity, edm_id, object_path)
            obj = edm.getEDMStringInstance(edm_data=edm_data, data_id=data_id, value_type=value_type)
            app.set(obj, app_obj_id)

        elif object_type == 'mupif.TemporalProperty':
            edm_data = client.getEDMData(edm_dbname, edm_entity, edm_id, object_path)
            obj = edm.getEDMTemporalPropertyInstance(edm_data=edm_data, data_id=data_id, value_type=value_type)
            app.set(obj, app_obj_id)

        elif object_type == 'mupif.PyroFile':
            edm_data = client.getEDMData(edm_dbname, edm_entity, edm_id, object_path)

            file_id = edm_data.get('FileID', None)
            if file_id is not None:
                # load from hdf5 file
                pfile, fn = client.getBinaryFileByID(file_id)
                with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
                    # full_path = "/home/stanislav/tmp/" + fn  # tempDir
                    full_path = tempDir + "/" + fn
                    f = open(full_path, 'wb')
                    f.write(pfile)
                    f.close()
                    pf = mupif.PyroFile(
                        filename=full_path,
                        mode='rb',
                        dataID=mupif.DataID[edm_data['DataID']]
                    )
                    getDaemon().register(pf)
                    app.set(pf, app_obj_id)

            # obj = edm.getEDMPyroFileInstance(edm_data=edm_data, data_id=data_id, value_type=value_type)
            # app.set(obj, app_obj_id)

        elif object_type.startswith('mupif.DataList') and edm_list is True:
            datalist_object_type = object_type.replace(']', '').split('[')[1]
            obj_list = []

            if datalist_object_type == 'mupif.Property':
                tot = len(edm_ids)
                cur = 0
                stage = 0
                for e_id in edm_ids:
                    edm_data = client.getEDMData(edm_dbname, edm_entity, e_id, object_path)
                    obj = edm.getEDMPropertyInstance(edm_data=edm_data, data_id=data_id, value_type=value_type)
                    obj_list.append(obj)
                    cur += 1
                    if cur / tot * 100 >= stage:
                        print("%d %%" % stage)
                        while stage <= cur / tot * 100:
                            stage += 10

            elif datalist_object_type == 'mupif.String':
                tot = len(edm_ids)
                cur = 0
                stage = 0
                for e_id in edm_ids:
                    edm_data = client.getEDMData(edm_dbname, edm_entity, e_id, object_path)
                    obj = edm.getEDMStringInstance(edm_data=edm_data, data_id=data_id, value_type=value_type)
                    obj_list.append(obj)
                    cur += 1
                    if cur / tot * 100 >= stage:
                        print("%d %%" % stage)
                        while stage <= cur / tot * 100:
                            stage += 10

            elif datalist_object_type == 'mupif.TemporalProperty':
                tot = len(edm_ids)
                cur = 0
                stage = 0
                for e_id in edm_ids:
                    edm_data = client.getEDMData(edm_dbname, edm_entity, e_id, object_path)
                    obj = edm.getEDMTemporalPropertyInstance(edm_data=edm_data, data_id=data_id, value_type=value_type)
                    obj_list.append(obj)
                    cur += 1
                    if cur / tot * 100 >= stage:
                        print("%d %%" % stage)
                        while stage <= cur / tot * 100:
                            stage += 10

            did = mupif.DataID[data_id.replace('mupif.DataID.', '')]
            datalist_instance = mupif.DataList(objs=obj_list, dataID=did)
            app.set(datalist_instance, app_obj_id)

        else:
            raise ValueError('Handling of EDM io param of type %s is not implemented' % object_type)

    else:
        if inp_record is not None:
            link_eid = inp_record.Link.ExecID
            link_name = inp_record.Link.Name
            link_oid = inp_record.Link.ObjID
            if link_eid != "" and link_name != "":
                # map linked value
                mapInput(
                    app=app,
                    eid=link_eid,
                    name=link_name,
                    obj_id=link_oid,
                    app_obj_id=app_obj_id,
                    object_type=object_type,
                    data_id=data_id,
                    linked_output=True
                )

            else:
                # map value from database record
                if object_type == 'mupif.Property':
                    file_id = inp_record.Object.get('FileID', None)
                    if file_id is None:
                        # property from dict
                        prop = mupif.ConstantProperty.from_db_dict(inp_record.Object)
                        app.set(prop, app_obj_id)
                    else:
                        # property from hdf5 file
                        pfile, fn = client.getBinaryFileByID(file_id)
                        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
                            full_path = tempDir + "/file.h5"
                            f = open(full_path, 'wb')
                            f.write(pfile)
                            f.close()
                            prop = mupif.ConstantProperty.loadHdf5(full_path)
                            app.set(prop, app_obj_id)

                elif object_type == 'mupif.String':
                    prop = mupif.String.from_db_dict(inp_record.Object)
                    app.set(prop, app_obj_id)

                elif object_type == 'mupif.PyroFile':
                    file_id = inp_record.Object.get('FileID', None)
                    if file_id is not None:
                        # load from hdf5 file
                        pfile, fn = client.getBinaryFileByID(file_id)
                        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
                            # full_path = "/home/stanislav/tmp/" + fn  # tempDir
                            full_path = tempDir + "/" + fn
                            f = open(full_path, 'wb')
                            f.write(pfile)
                            f.close()
                            pf = mupif.PyroFile(filename=full_path, mode='rb')
                            getDaemon().register(pf)
                            app.set(pf, app_obj_id)

                elif object_type == 'mupif.HeavyStruct':
                    file_id = inp_record.Object.get('FileID', None)
                    if file_id is not None:
                        # load from hdf5 file
                        pfile, fn = client.getBinaryFileByID(file_id)
                        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
                            full_path = tempDir + "/file.h5"
                            f = open(full_path, 'wb')
                            f.write(pfile)
                            f.close()
                            hs = mupif.HeavyStruct(h5path=full_path, mode='copy-readwrite', id=mupif.DataID[data_id])
                            # hs = hs.deepcopy()
                            getDaemon().register(hs)
                            hs.exposeData()
                            app.set(hs, app_obj_id)

                elif object_type == 'mupif.Field':
                    file_id = inp_record.Object['FileID']
                    if file_id is not None:
                        # load from hdf5 file
                        pfile, fn = client.getBinaryFileByID(file_id)
                        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
                            full_path = tempDir + "/file.h5"
                            f = open(full_path, 'wb')
                            f.write(pfile)
                            f.close()
                            field = mupif.Field.makeFromHdf5(fileName=full_path)[0]
                            app.set(field, app_obj_id)
                else:
                    raise ValueError('Handling of io param of type %s is not implemented' % object_type)


def getOntoBaseObjectByName(objects, name):
    for i in objects:
        if i.Name == name:
            return i
    return None

def _attemptEpoch():
    """
    Return the lease epoch of the current attempt (from ``MUPIFDB_LEASE``, set by the scheduler), or None (standalone run).

    Each attempt to run an execution (claim or takeover) has its own epoch; EDM objects created by
    an attempt are stamped with it.
    """
    from mupifDB.api.client_util import currentLease
    lease = currentLease()
    if not lease:
        return None
    from mupifDB.api.leases import parseLease
    return parseLease(lease)[2]


def _markOrphaned(obo, ids, eid, epoch):
    """
    Mark EDM output objects of an earlier attempt of the execution as orphaned (best effort).

    The EDM API cannot delete objects (they form graphs across collections), so the objects stay;
    the mark tells they are not results of the execution (``meta.orphaned``), for a later purge.
    """
    for old in ids:
        try:
            client.setEDMData(DBName=obo.DBName, Type=obo.EDMEntity, ID=old, path="meta", data={"execution": eid, "orphaned": True, "replacedByEpoch": epoch})
        except Exception as e:
            print(f"Could not mark EDM object {obo.DBName}/{obo.EDMEntity}/{old} of an earlier attempt as orphaned: {e}")


def createOutputEDMMappingObjects(app, eid, outputs):
    """
    Create the EDM objects the outputs of an execution are written into (mappings with ``createFrom`` or ``createNew``).

    Every attempt to run the execution creates fresh objects, even if an earlier attempt created
    some already (their IDs are on the execution record): with several schedulers, an earlier
    attempt cut off from the database may still be writing into its objects; the new attempt must
    not share them. The earlier objects are marked orphaned; the new ones are stamped with the
    execution and the attempt's lease epoch (``meta``). Mappings to objects given by the user (no
    ``createFrom``/``createNew``) are used as they are.
    """
    execution = client.getExecutionRecord(eid)
    OBO = execution.EDMMapping
    epoch = _attemptEpoch()
    stamp = {"execution": eid} | ({"epoch": epoch} if epoch is not None else {})
    if len(OBO):
        print("Creating EDM output objects")
        outputs = client.getExecutionOutputRecord(eid)
        edmpaths = []
        for path in [out.EDMPath for out in outputs]:
            if path is not None and path != '':
                edmpaths.append(path)

        for obo in OBO:
            if obo.createFrom is not None or obo.createNew:
                # objects of an earlier attempt: replaced (see above)
                previous = ([obo.id] if obo.id else []) + [i for i in (obo.ids or []) if i and i != obo.id]
                created = False
                if obo.createFrom is not None:
                    source_obo = getOntoBaseObjectByName(OBO, obo.createFrom)
                    if source_obo is not None:
                        if source_obo.id is not None and source_obo.id != '':
                            edm_name = obo.Name
                            valid_emdpaths = filter(lambda p: p.startswith(edm_name), edmpaths)
                            valid_emdpaths = [p.replace(obo.Name+'.', '') for p in valid_emdpaths]

                            safe_links = client.getSafeLinks(
                                DBName=source_obo.DBName,
                                Type=source_obo.EDMEntity,
                                ID=source_obo.id,
                                paths=valid_emdpaths
                            )

                            if obo.EDMList:
                                num = getEDMListLength(app=app, eid=eid, edm_name=obo.Name, outputs=outputs)
                                new_ids = []
                                for i in range(0, num):
                                    new_id = client.cloneEDMData(
                                        DBName=source_obo.DBName,
                                        Type=source_obo.EDMEntity,
                                        ID=source_obo.id,
                                        shallow=safe_links
                                    )
                                    new_ids.append(new_id)
                                client.setExecutionOntoBaseObjectIDs(eid, name=obo.get('Name'), value=new_ids)
                                created = True
                                for new_id in new_ids:
                                    client.setEDMData(DBName=obo.DBName, Type=obo.EDMEntity, ID=new_id, path="meta", data=stamp)
                            else:
                                new_id = client.cloneEDMData(
                                    DBName=source_obo.DBName,
                                    Type=source_obo.EDMEntity,
                                    ID=source_obo.id,
                                    shallow=safe_links
                                )
                                client.setExecutionOntoBaseObjectID(eid, name=obo.Name, value=new_id)
                                created = True
                                client.setEDMData(DBName=obo.DBName, Type=obo.EDMEntity, ID=new_id, path="meta", data=stamp)

                elif obo.createNew:
                    edm_name = obo.Name
                    valid_emdpaths = filter(lambda p: p.startswith(edm_name), edmpaths)
                    # FIXME: should anchor the match to the beginning only
                    valid_emdpaths = [p.replace(obo.Name + '.', '') for p in valid_emdpaths] 

                    new_id = client.createEDMData(
                        DBName=obo.DBName,
                        Type=obo.EDMEntity,
                        data=obo.createNew
                    )
                    client.setExecutionOntoBaseObjectID(eid, name=obo.Name, value=new_id)
                    created = True
                    client.setEDMData(DBName=obo.DBName, Type=obo.EDMEntity, ID=new_id, path="meta", data=stamp)
                if created:
                    _markOrphaned(obo, previous, eid, epoch)
        print("Creating EDM output objects finished")


def mapInputs(app, eid):
    execution = client.getExecutionRecord(eid)
    workflow = client.getWorkflowRecord(execution.WorkflowID, execution.WorkflowVersion)
    workflow_input_templates = workflow.IOCard.Inputs

    for input_template in workflow_input_templates:
        print("Mapping input " + str(input_template))
        name = input_template.Name
        object_type = input_template.Type
        data_id = input_template.TypeID
        # try to get raw PID from typeID
        match = re.search(r'\w+\Z', data_id)
        if match:
            data_id = match.group()

        objID = input_template.ObjID
        if not ObjIDIsIterable(objID):
            objID = [objID]

        edmlist = False
        edmpath = input_template.EDMPath
        edm_base_objects = execution.EDMMapping
        if edmpath is not None:
            splitted = edmpath.split('.', 1)
            base_object_name = splitted[0]
            for i in edm_base_objects:
                if i.Name == base_object_name:
                    edmlist = i.EDMList if i.EDMList is not None else False
                    break

        for oid in objID:
            mapInput(
                app=app,
                eid=eid,
                name=name,
                obj_id=oid,
                app_obj_id=oid,
                data_id=data_id,
                object_type=object_type,
                edm_path=input_template.EDMPath,
                edm_base_objects=execution.EDMMapping,
                value_type=input_template.ValueType,
                edm_list=edmlist
            )


def getEDMListLength(app, eid, edm_name, outputs):
    for outitem in outputs:
        if outitem.get('EDMList', False) is True:
            name = outitem['Name']
            object_type = outitem['Type']
            typeID = outitem.TypeID
            # try to get raw PID from typeID
            match = re.search(r'\w+\Z', typeID)
            if match:
                typeID = match.group()

            objID = outitem.ObjID
            if not ObjIDIsIterable(objID):
                objID = [objID]

            for oid in objID:
                edmpath = outitem.EDMPath
                if edmpath is not None:
                    edmpath_base = edmpath.split('.')[0] if len(edmpath.split('.')) else None
                    if edmpath_base == edm_name:
                        obj = app.get(mupif.DataID[typeID], None, oid)
                        if obj.isInstance(mupif.DataList):
                            return len(obj.objs)

    return 0


def setEDMDataToList(dbname, edmentity, edm_ids, object_path, data):
    tot = len(edm_ids)
    cur = 0
    stage = 0
    for edm_id in edm_ids:
        client.setEDMData(dbname, edmentity, edm_id, object_path, data=data)
        cur += 1
        if cur / tot * 100 >= stage:
            print("%d %%" % stage)
            while stage <= cur / tot * 100:
                stage += 10


def mapOutput(app, eid, name, obj_id, data_id, time, object_type, edm_path=None, edm_base_objects={}, edm_list=False):
    if object_type == 'mupif.Property':
        prop = app.get(mupif.DataID[data_id], time, obj_id)

        if prop.valueType in [mupif.ValueType.Scalar, mupif.ValueType.Vector, mupif.ValueType.Tensor]:
            if edm_path is not None:
                splitted = edm_path.split('.', 1)
                base_object_name = splitted[0]
                object_path = splitted[1]
                # find base object info
                info = {}
                for i in edm_base_objects:
                    if i.Name == base_object_name:
                        info = i
                data = prop.to_db_dict(dialect='edm')
                if edm_list is True:
                    setEDMDataToList(info.DBName, info.EDMEntity, info.ids, object_path, data=data)
                else:
                    client.setEDMData(info.DBName, info.EDMEntity, info.id, object_path, data=data)
            else:
                client.setExecutionOutputObject(eid, name, obj_id, prop.to_db_dict())
        elif prop.valueType in [mupif.ValueType.ScalarArray, mupif.ValueType.VectorArray, mupif.ValueType.TensorArray]:
            with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
                full_path = tempDir + "/file.h5"
                prop.saveHdf5(full_path)
                if edm_path is not None:
                    splitted = edm_path.split('.', 1)
                    base_object_name = splitted[0]
                    object_path = splitted[1]
                    # find base object info
                    info = {}
                    for i in edm_base_objects:
                        if i.Name == base_object_name:
                            info = i
                    fileID = None
                    with open(full_path, 'rb') as f:
                        fileID = client.uploadEDMBinaryFile(info.DBName, f)
                        f.close()
                    if fileID is not None:
                        data = {
                            "ClassName": "ConstantProperty",
                            "FileID": fileID,
                            "ValueType": prop.valueType.name,
                            "DataID": prop.propID.name
                        }
                        if edm_list is True:
                            setEDMDataToList(info.DBName, info.EDMEntity, info.ids, object_path, data=data)
                        else:
                            client.setEDMData(info.DBName, info.EDMEntity, info.id, object_path, data=data)
                    else:
                        raise ConnectionError("hdf5 file was not saved")

                else:
                    fileID = None
                    with open(full_path, 'rb') as f:
                        fileID = client.uploadBinaryFile(f)
                        f.close()
                    if fileID is not None:
                        client.setExecutionOutputObject(eid, name, obj_id, {'FileID': fileID})
                    else:
                        raise ConnectionError("hdf5 file was not saved")

    elif object_type == 'mupif.TemporalProperty':
        prop = app.get(mupif.DataID[data_id], time, obj_id)
        if edm_path is not None:
            splitted = edm_path.split('.', 1)
            base_object_name = splitted[0]
            object_path = splitted[1]
            # find base object info
            info = {}
            for i in edm_base_objects:
                if i.Name == base_object_name:
                    info = i
            data = prop.to_db_dict(dialect='edm')
            if edm_list is True:
                setEDMDataToList(info.DBName, info.EDMEntity, info.ids, object_path, data=data)
            else:
                client.setEDMData(info.DBName, info.EDMEntity, info.id, object_path, data=data)
        else:
            client.setExecutionOutputObject(eid, name, obj_id, prop.to_db_dict())

    elif object_type == 'mupif.String':
        prop = app.get(mupif.DataID[data_id], time, obj_id)
        if edm_path is not None:
            splitted = edm_path.split('.', 1)
            base_object_name = splitted[0]
            object_path = splitted[1]
            # find base object info
            info = {}
            for i in edm_base_objects:
                if i.Name == base_object_name:
                    info = i
            # set the desired object
            data = prop.to_db_dict(dialect='edm')
            if edm_list is True:
                setEDMDataToList(info.DBName, info.EDMEntity, info.ids, object_path, data=data)
            else:
                client.setEDMData(info.DBName, info.EDMEntity, info.id, object_path, data=data)
        else:
            client.setExecutionOutputObject(eid, name, obj_id, prop.to_db_dict())

    elif object_type.startswith('mupif.DataList'):
        dl = app.get(mupif.DataID[data_id], time, obj_id)
        if edm_path is not None and edm_list is True:
            splitted = edm_path.split('.', 1)
            base_object_name = splitted[0]
            object_path = splitted[1]
            # find base object info
            info = {}
            for i in edm_base_objects:
                if i.Name == base_object_name:
                    info = i
            ids = info.ids
            if len(ids) == len(dl.objs):
                for idx in range(0, len(ids)):
                    data = dl.objs[idx].to_db_dict(dialect='edm')
                    client.setEDMData(info.DBName, info.EDMEntity, ids[idx], object_path, data=data)
            else:
                raise ValueError('The length of the DataList does not match the length of the EDM objects list. (%d x %s)' % (len(ids), len(dl.objs)))
        else:
            raise ValueError(f'Handling of io param of type {object_type}%s not implemented')

    elif object_type == 'mupif.PyroFile':
        pf = app.get(mupif.DataID[data_id], time, obj_id)
        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
            fn = pf.getBasename()
            full_path = tempDir + "/" + fn
            mupif.PyroFile.copy(pf, full_path)
            fileID = None
            with open(full_path, 'rb') as f:
                fileID = client.uploadBinaryFile(f)
                f.close()
            if fileID is not None:
                if edm_path is not None:
                    splitted = edm_path.split('.', 1)
                    base_object_name = splitted[0]
                    object_path = splitted[1]
                    # find base object info
                    info = {}
                    for i in edm_base_objects:
                        if i.Name == base_object_name:
                            info = i
                    if edm_list is True:
                        setEDMDataToList(info.DBName, info.EDMEntity, info.ids, object_path, data={"FileID": fileID})
                    else:
                        client.setEDMData(info.DBName, info.EDMEntity, info.id, object_path, data={"FileID": fileID})
                else:
                    client.setExecutionOutputObject(eid, name, obj_id, {'FileID': fileID})
            else:
                print("PyroFile file was not saved")

    elif object_type == 'mupif.HeavyStruct':
        hs = app.get(mupif.DataID[data_id], time, obj_id)
        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
            full_path = tempDir + "/file.h5"
            hs_copy = hs.deepcopy()
            hs.moveStorage(full_path)
            fileID = None
            with open(full_path, 'rb') as f:
                fileID = client.uploadBinaryFile(f)
                f.close()
            if fileID is not None:
                client.setExecutionOutputObject(eid, name, obj_id, {'FileID': fileID})
            else:
                print("hdf5 file was not saved")

    elif object_type == 'mupif.Field':
        field = app.get(mupif.DataID[data_id], time, obj_id)
        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
            full_path = tempDir + "/file.h5"
            field.toHdf5(fileName=full_path)
            fileID = None
            with open(full_path, 'rb') as f:
                fileID = client.uploadBinaryFile(f)
                f.close()
            if fileID is not None:
                client.setExecutionOutputObject(eid, name, obj_id, {'FileID': fileID})
            else:
                print("hdf5 file was not saved")

    elif object_type == 'mupif.TemporalField':
        field = app.get(mupif.DataID[data_id], time, obj_id)
        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
            full_path = tempDir + "/file.h5"
            field.toHdf5(full_path)
            fileID = None
            with open(full_path, 'rb') as f:
                fileID = client.uploadBinaryFile(f)
                f.close()
            if fileID is not None:
                client.setExecutionOutputObject(eid, name, obj_id, {'FileID': fileID})
            else:
                print("hdf5 file was not saved")

    else:
        raise ValueError(f'Handling of io param of type {object_type} not implemented' % object_type)


def mapOutputs(app, eid, time):
    outputs = client.getExecutionOutputRecord(eid)
    createOutputEDMMappingObjects(app=app, eid=eid, outputs=outputs)
    execution = client.getExecutionRecord(eid)

    for outitem in outputs:
        print("Mapping output " + str(outitem))
        name = outitem.Name
        object_type = outitem.Type
        typeID = outitem.TypeID
        if typeID:
            # try to get raw PID from typeID
            match = re.search(r'\w+\Z', typeID)
            if match:
                typeID = match.group()

        objID = outitem.ObjID
        if not ObjIDIsIterable(objID):
            objID = [objID]

        for oid in objID:
            edmlist = False
            edmpath = outitem.EDMPath
            edm_base_objects = execution.EDMMapping
            if edmpath is not None:
                splitted = edmpath.split('.', 1)
                base_object_name = splitted[0]
                for i in edm_base_objects:
                    if i.Name == base_object_name:
                        edmlist = i.EDMList
                        break

            mapOutput(
                app=app,
                eid=eid,
                name=name,
                obj_id=oid,
                data_id=typeID,
                time=time,
                object_type=object_type,
                edm_path=edmpath,
                edm_base_objects=edm_base_objects,
                edm_list=edmlist  # outitem.get('EDMList', False)
            )
