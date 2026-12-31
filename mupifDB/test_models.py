import pytest
import sys
import time
import socket
from rich.pretty import pprint
from rich import print_json

import logging
logging.basicConfig()
log=logging.getLogger()


from pathlib import Path
#sys.path.append(Path(__file__).absolute()/'..')

from . import models

from bson.objectid import ObjectId

sampleId=ObjectId('6709724d88e11a5a42f7caea')

class TestModels:
    def test_01_strictbase(self):
        '''
        Models derived from StrictBase refuse unknown keys (a second model_config assignment used to drop
        extra='forbid', so all of them accepted any key) and still accept their fields by name or by alias.
        '''
        import pydantic
        with pytest.raises(pydantic.ValidationError, match='Extra inputs are not permitted'):
            models.DbRef_Model.model_validate(dict(where='x', id='1', foo='bar'))
        with pytest.raises(pydantic.ValidationError, match='Extra inputs are not permitted'):
            models.MongoObj_Model.model_validate(dict(_id=sampleId, typo=1))
        assert models.MongoObj_Model.model_validate(dict(_id=sampleId)).dbID==str(sampleId)
        assert models.MongoObj_Model(dbID=str(sampleId)).dbID==str(sampleId)
        # a misspelt EDMMapping key is refused (it used to turn an output root into an input root)
        with pytest.raises(pydantic.ValidationError, match='Extra inputs are not permitted'):
            models.EDMMapping_Model.model_validate(dict(Name='BS_out',EDMEntity='Beam',EDMList=False,createfrom='BS_in'))
        # mirrors of mupif's metadata keep the keys mupif adds (mupif.meta.BaseMeta allows any), and store them
        out=models.Workflow_Model.IOCard_Model.Output_Model.model_validate(dict(Name='x',Type='mupif.Property',Type_ID='mupif.DataID.PID_Length',
            Units='m',Required=False,Origin='',SomethingNew=1))
        assert out.model_dump()['SomethingNew']==1 and out.model_dump()['Origin']==''
        m=models.Workflow_Model.Model_Model.model_validate(dict(Name='m',Module='mod',Class='C',SomethingNew=1))
        assert m.Module=='mod' and m.model_dump()['SomethingNew']==1
    def test_02_mongoobj(self):
        # test DatabasID annotated type (converts bson.objectid.ObjectId to str, when loading from database)
        m=models.MongoObj_Model.model_validate(dict(_id=sampleId))
        # passing _id from python side (not as dict, e.g. from db) is an error, since python uses dbID
        with pytest.raises(TypeError): models.MongoObj_Model.model_validate(_id=sampleId)
        assert m.dbID==str(sampleId)
        assert type(m.dbID)==str
        # dbID attribute is dumped as _id, automatically (StrictBase defined model_dump with by_alias=True by default)
        assert '_id' in m.model_dump() and 'dbID' not in m.model_dump()
        # model_dump_db: don't remove _id when not None
        assert '_id' in m.model_dump_db()
        m2=models.MongoObj_Model()
        # but here _id is None (default), so will not be in the dump at all
        assert '_id' not in m2.model_dump_db()

    def test_03_execution_profiles(self):
        # workflow records store the models' ModelID and the execution profiles of the metadata
        # (as mupif's getAllMetadata() gives them, with keys the record does not know)
        md=dict(wid='w',Description='',UseCase='u',IOCard=dict(Inputs=[],Outputs=[]),modulename='m',classname='C',
            Models=[dict(Name='m',Jobmanager='CVUT.demo01',ModelID='demo01',Module='',Class='')],
            ExecutionProfiles=[dict(Name='fast',Cost='$',Description='',Models=[dict(Name='m',RequiredModelMetadata=['Runtime_seconds'],OptionalModelMetadata=[])])])
        w=models.Workflow_Model.model_validate(md)
        assert w.Models[0].ModelID=='demo01'
        assert w.ExecutionProfiles[0].Models[0].RequiredModelMetadata==['Runtime_seconds']
        # records stored before: no ModelID, no profiles (only the default one)
        old=models.Workflow_Model.model_validate({k:v for k,v in md.items() if k!='ExecutionProfiles'}|dict(Models=[dict(Name='m',Jobmanager='CVUT.demo01')]))
        assert old.ExecutionProfiles==[] and old.Models[0].ModelID is None
    def test_04_execution_model_servers(self):
        # executions: the default profile and no model servers unless set
        e=models.WorkflowExecution_Model.model_validate(dict(WorkflowID='w',WorkflowVersion=1,CreatedDate='2026-11-23T10:00:00',RequestedBy='x',Inputs='',Outputs=''))
        assert e.ExecutionProfileIndex==-1 and e.ModelServers=={}
        e=models.WorkflowExecution_Model.model_validate(e.model_dump()|dict(ExecutionProfileIndex=1,ModelServers={'m':'CVUT.demo01~node2'}))
        assert e.ModelServers=={'m':'CVUT.demo01~node2'}
        assert models.WorkflowExecutionCreate_Model(wid='w',version=1).ExecutionProfileIndex==-1
    def test_05_model_packages(self):
        import pydantic
        # a published model package (collection Models)
        p=models.ModelPackage_Model.model_validate(dict(ID='m',Version='1.2',Entrypoint='pkg.mod:M',Runtime=dict(Type='pixi'),
            Digest='sha256:'+'0'*64,GridFSID='abc',PublishedDate='2026-11-25T10:00:00'))
        assert p.Runtime.Environment=='default' and p.RequiresHost==[]
        with pytest.raises(pydantic.ValidationError):
            models.ModelPackage_Model.model_validate(p.model_dump()|dict(Runtime=dict(Type='docker')))
        # workflow models may pin a package version; executions record the packages they ran
        w=models.Workflow_Model.Model_Model(Name='m',ModelID='m',ModelVersion='1.2')
        assert w.ModelVersion=='1.2' and models.Workflow_Model.Model_Model(Name='m').ModelVersion is None
        e=models.WorkflowExecution_Model.model_validate(dict(WorkflowID='w',WorkflowVersion=1,CreatedDate='2026-11-23T10:00:00',RequestedBy='x',Inputs='',Outputs=''))
        assert e.ModelPackages=={}
        e=models.WorkflowExecution_Model.model_validate(e.model_dump()|dict(ModelPackages={'m':dict(ID='m',Version='1.2',Digest='sha256:'+'0'*64)}))
        assert e.ModelPackages['m'].Version=='1.2'
