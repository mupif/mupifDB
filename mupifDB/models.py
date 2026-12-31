import datetime
import pydantic
from pydantic.networks import IPvAnyAddress
from pydantic import BaseModel, Field, AliasChoices, BeforeValidator
from typing import Any, List, Literal, Optional, Iterator, TypeVar, Callable, Annotated, Dict, Tuple
import bson.objectid
from bson.errors import InvalidId
from pydantic_core import CoreSchema, PydanticCustomError, core_schema

DatabaseID = Annotated[str, BeforeValidator(lambda x: str(x) if isinstance(x,bson.objectid.ObjectId) else x)]

# for backwards compat only: load None where (possibly empty) string is required now
Str_EmptyFromNone=Annotated[str, BeforeValidator(lambda x: '' if x is None else x)]
# opposite: saved as empty string, but should be loaded as None if empty
None_FromEmptyStr=Annotated[None, BeforeValidator(lambda x: None if x == '' else x)]
# bool which can be loaded from None (and becomes False)
Bool_FalseFromNone=Annotated[bool, BeforeValidator(lambda x: False if x is None else x)]


ExecutionStatus_Literal=Literal['Created','Pending','Scheduled','Running','Finished','Failed']

class StrictBase(pydantic.BaseModel):
    """
    Base of the database models: unknown keys are refused, fields are accepted by name or by alias.

    The extra functions override pydantic defaults https://github.com/pydantic/pydantic/issues/10141
    so that aliased fields are always (de)serialized as the alias name, but exposed as the orignal name in python
    (e.g. _id and dbID)

    (``extra='forbid'`` and ``populate_by_name`` used to be set by two assignments of ``model_config``; the second
    replaced the first, so every model accepted, and silently kept, any key.)
    """
    model_config = pydantic.ConfigDict(extra='forbid', populate_by_name=True)

    def model_dump(self, **kwargs: Any) -> dict[str, Any]:
        kwargs.setdefault("by_alias", True)
        return super().model_dump(**kwargs)

    def model_dump_json(self, **kwargs: Any) -> str:
        kwargs.setdefault("by_alias", True)
        return super().model_dump_json(**kwargs)

class MupifMetadata_Base(StrictBase):
    """
    Base of the models mirroring parts of mupif's metadata (``mupif.meta``): unknown keys are kept and stored.

    mupif's metadata classes accept any extra key (``BaseMeta`` has ``extra='allow'``), and mupif adds keys over time;
    a workflow carrying them must still be accepted, and stored completely. The keys mupifDB reads are declared and
    validated. (The ``EDMMapping`` entries are not of this kind: their keys are a closed set, and a misspelt key
    changes what the execution does; see :class:`EDMMapping_Model`.)
    """
    model_config = pydantic.ConfigDict(extra='allow', populate_by_name=True)


class DbRef_Model(StrictBase):
    where: str
    id: str

class TEMP_DbLookup_Model(StrictBase):
    where: str
    attrs: List[str]
    values: List[str|int]

class MongoObjBase_Model(StrictBase):
    dbID: Optional[DatabaseID]=Field(None, alias='_id') # type: ignore[arg-type]
    def model_dump_db(self):
        '''
        MongoDB-specific enhancement: with _id=None (default), mongoDB would use _id:null instead of treating it as unset. Therefore remove it from the dump if None.
        If it is ever decided that unset (or default-value) attributes should not be dumped, this could be set on the entire model using model_config, but just for a single attribute.
        '''
        ret=self.model_dump(mode='json')
        if '_id' in ret and ret['_id'] is None: del ret['_id']
        return ret
    def TEMP_getChildren(self) -> List[Tuple[str,DbRef_Model]]: return []
    def TEMP_getLookupChildren(self) -> List[TEMP_DbLookup_Model]: return []

import abc


class ObjectWithParent_Mixin(abc.ABC):
    @abc.abstractmethod
    def TEMP_mongoParentQuerySet(self) -> Tuple[Dict,Dict]: pass


class GridFSFile_Model(MongoObjBase_Model,ObjectWithParent_Mixin):
    '''A file in GridFS (collection ``fs.files``), with the fields of the GridFS specification.'''
    length: int
    chunkSize: int
    uploadDate: datetime.datetime
    metadata: Dict[str,Any]={}
    filename: Optional[str]=None
    #: deprecated by the GridFS specification (put it in metadata), written by older clients
    contentType: Optional[str]=None
    #: deprecated by the GridFS specification, written by older clients
    aliases: Optional[List[str]]=None
    #: deprecated by the GridFS specification, written by older clients (pymongo < 4)
    md5: Optional[str]=None
    # enable to make parent mandatory when validating the model
    if 0:
        @pydantic.field_validator('metadata')
        @classmethod
        def validate_metadata_parent(cls, md: Dict[str,Any]):
            assert 'parent' in md
            DbRef_Model.model_validate(md['parent'])
            return md
    # emulate parent as property, dynamically get/set via metadata (API in alignment with MongoObj_Model which store it in the db directly)
    @property
    def parent(self):
        if parent:=self.metadata.get('parent',None): return DbRef_Model.model_validate(parent)
        return None
    @parent.setter
    def parent(self,parent):
        if 'parent' in self.metadata: raise RuntimeError(f'Parent is already defined: {self.metadata["parent"]=}.')
        self.metadata['parent']=parent.model_dump(mode='json')
    def TEMP_mongoParentQuerySet(self) -> Tuple[Dict,Dict]:
        assert 'parent' in self.metadata
        DbRef_Model.model_validate(self.metadata['parent'])
        return {'_id': bson.objectid.ObjectId(self.dbID)}, {'$set':{'metadata':self.metadata}}


class MongoObj_Model(MongoObjBase_Model, ObjectWithParent_Mixin):
    # remove Optional to make parent mandatory when validating the model
    parent: Optional[DbRef_Model]=None
    def TEMP_mongoParentQuerySet(self) -> Tuple[Dict,Dict]:
        assert self.parent is not None
        return {'_id': bson.objectid.ObjectId(self.dbID)}, {'$set':{'parent':self.parent.model_dump(mode='json')}}

class UseCase_Model(MongoObj_Model):
    ucid: str
    Description: str=''
    def TEMP_getLookupChildren(self) -> List[TEMP_DbLookup_Model]: return [TEMP_DbLookup_Model(where=where,attrs=['UseCase'],values=[self.ucid]) for where in ('Workflows','WorkflowsHistory')]

class EDMMapping_Model(StrictBase):
    '''
    A root entity of the EDM a workflow works with (an item of ``EDMMapping`` of the workflow
    metadata); in an execution record, also the entity (or entities) chosen or created for it.

    A root with ``createFrom`` or ``createNew`` is an output root, created by the execution;
    otherwise it is an input root, chosen by the user.
    '''
    #: ID of the entity (roots without ``EDMList``)
    id: Optional[str]=None
    #: IDs of the entities (roots with ``EDMList``)
    ids: Optional[List[str]]=[]
    #: name of the root, the first element of ``EDMPath`` of inputs and outputs
    Name: Str_EmptyFromNone=''
    #: entity type
    EDMEntity: Str_EmptyFromNone=''
    #: the root is a list of entities (``ids``); its inputs and outputs are DataLists
    EDMList: bool=False
    #: EDM database
    DBName: Str_EmptyFromNone=''
    OptionsFilter: Dict[str,str]={}
    #: output root created as a new entity from this data (attributes, as for POST /api/EDM/{db}/{type}); ``{}``: an empty entity
    createNew: Optional[Dict[str,Any]]=None
    #: output root created as a clone of the root of this name
    createFrom: Optional[str]=None
    # ioType: Optional[Literal['output','input']]=None

    @pydantic.field_validator('createNew', mode='before')
    @classmethod
    def _createNew_legacy(cls, v):
        '''
        Records stored when ``createNew`` was a model of entity IDs carry ``{"id": None, "ids": []}``
        (its dump), which stood for "create an empty entity": read it as ``{}``.
        '''
        if isinstance(v, dict) and v and set(v.keys()) <= {'id', 'ids'} and v.get('id') is None and not v.get('ids'):
            return {}
        return v

    def isOutput(self) -> bool:
        'Whether the root is created by the execution (``createFrom`` or ``createNew``), i.e. an output root.'
        return self.createFrom is not None or self.createNew is not None

class InputOutputBase_Model(MupifMetadata_Base):
    Name: str
    Description: Optional[str]=None
    Type: str
    Type_ID: str = Field('',alias=AliasChoices('Type_ID','TypeID'))   # XXX deema: '' as default     # type: ignore[arg-type]
    ValueType: Literal['Vector','Scalar','Tensor','ScalarArray','VectorArray','TensorArray','']='Scalar'  # deema: allow ''
    Units: str
    # XXX: disallow None, since that can be emulated via '' or [] ??, and needs special-casing in code?
    ObjID: Str_EmptyFromNone|List[str]|None = Field([],alias=AliasChoices('ObjID','Obj_ID'))  # type: ignore[arg-type] # XXX: test reads None
    EDMPath: Optional[str]=None
    # allow transparent read-only access as TypeID from python as well
    @property
    def TypeID(self) -> str: return self.Type_ID


class IODataRecordItem_Model(InputOutputBase_Model):
    class Link_Model(StrictBase):
        ExecID: Str_EmptyFromNone='' # XXX: test loads None
        Name:   Str_EmptyFromNone='' # XXX: test loads None
        ObjID:  Str_EmptyFromNone='' # XXX: test loads None
    Value: Optional[dict[str,Any]|str]=None # deema: allow str
    Link: Link_Model=Link_Model()
    # links to fs.files
    FileID: Optional[str]=None
    Compulsory: Optional[bool]=False # deema: allow None
    Object: dict[str,Any]={}
    edmEntityId: Optional[str] = None
    edmEntityType: Optional[str] = None
    edmEntityDatabase: Optional[str] = None
    def TEMP_getChildren(self) -> List[Tuple[str,DbRef_Model]]:
        return [('FileID',DbRef_Model(where=where,id=id)) for where,id in [('fs.files',self.FileID)] if id is not None and id!='']

class IODataRecord_Model(MongoObj_Model):
    DataSet: List[IODataRecordItem_Model]=[]
    Name: str=''
    Type: Literal['Inputs','Outputs']


class WorkflowExecutionCreate_Model(StrictBase):
    wid: str
    version: int
    ip: Optional[str]=''
    no_edm: bool=False
    ExecutionProfileIndex: int=Field(-1, description='Execution profile of the workflow to run the execution with (index into its ExecutionProfiles); negative: the default profile (any compatible model server, the least loaded).')


def effectiveTimeout(meta: Dict[str,Any]) -> int:
    '''
    The maximum run time (seconds) declared by workflow metadata *meta* (as ``getAllMetadata()`` gives them):
    ``Timeout`` if positive, else the deprecated ``Execution.Timeout`` (which mupif's schema used to document), else 0
    (no limit). The same rule as ``mupif.meta.effectiveTimeout``, here so that older mupif versions are served too.

    :param dict meta: the workflow metadata
    :rtype: int
    '''
    top = int(meta.get('Timeout') or 0)
    if top > 0: return top
    return max(int((meta.get('Execution') or {}).get('Timeout') or 0), 0)


class Workflow_Model(MongoObj_Model):
    class Model_Model(MupifMetadata_Base):
        '''
        A model of the workflow (from its metadata ``Models``; other keys of mupif's metadata are kept). A remote model runs on a model server
        which carries the tag ``Jobmanager`` (any instance of that model server) or, if given,
        ``ModelID:<ModelID>`` (any model server of that model); see mupif.modelplacement.
        '''
        Name: str
        #: (local model) module and class of the model (mupif.meta.ModelInWorkflowMeta)
        Module: str=''
        Class: str=''
        Jobmanager: str=''
        ModelID: Optional[str]=None
        #: version of the model package an execution server runs (with ModelID); None: the latest one
        ModelVersion: Optional[str]=None
        Instantiate: Optional[bool]=None
    class ExecutionProfile_Model(pydantic.BaseModel):
        '''
        An execution profile of the workflow (from its metadata ``ExecutionProfiles``): requirements
        on the model servers its models run on. Selected per execution by ``ExecutionProfileIndex``.
        Unknown keys are kept, so that newer mupif metadata is stored completely.
        '''
        model_config=pydantic.ConfigDict(extra='allow')
        class ModelConfiguration_Model(pydantic.BaseModel):
            model_config=pydantic.ConfigDict(extra='allow')
            #: name of the model in the workflow
            Name: str
            #: nameserver tags a model server must all carry
            RequiredModelMetadata: List[str]=[]
            #: nameserver tags preferring a model server
            OptionalModelMetadata: List[str]=[]
        Name: str
        Cost: str=''
        Description: str=''
        Models: List[ModelConfiguration_Model]=[]
    class IOCard_Model(StrictBase):
        class Input_Model(InputOutputBase_Model):
            Compulsory: bool = Field(...,validation_alias='Required')
            Set_at: Literal['timestep','initialization']='timestep'
        class Output_Model(InputOutputBase_Model):
            EDMList: Bool_FalseFromNone=False # XXX: document
        Inputs: List[Input_Model]
        Outputs: List[Output_Model]
    wid: str
    Description: str
    GridFSID: Optional[str] = None
    UseCase: str
    IOCard: IOCard_Model
    modulename: str
    classname: str
    Models: List[Model_Model]=[] # XXX: test needs unset
    EDMMapping: List[EDMMapping_Model]=[]
    Version: int=1
    Timeout: int=Field(0, ge=0, description='Maximum run time of one execution in seconds, from the workflow metadata ("Timeout"); 0: no limit. The scheduler stops executions exceeding it.')
    ExecutionProfiles: List[ExecutionProfile_Model]=Field([], description='Execution profiles from the workflow metadata; an execution selects one by ExecutionProfileIndex.')

    def TEMP_getLookupChildren(self) -> List[TEMP_DbLookup_Model]: return [TEMP_DbLookup_Model(where='WorkflowExecutions',attrs=['WorkflowID','WorkflowVersion'],values=[self.wid,self.Version])]


class ModelPackageRef_Model(StrictBase):
    '''
    A model package as run by an execution (see mupif.executionserver): what was run exactly, the
    digest identifying the content of the package.
    '''
    ID: str
    Version: str
    Digest: str


class ModelPackage_Model(MongoObj_Model):
    '''
    A model package published to the registry (collection ``Models``; see mupif.modelpackage).

    Execution servers run it on demand, given its ``ID`` (and ``Version``, else the latest one). The
    manifest fields (``ID`` ... ``Description``) are read from ``mupif-model.toml`` of the uploaded
    archive and validated by mupif's ``ModelPackageManifest``; the archive itself is in GridFS.
    A version is immutable: (``ID``, ``Version``) is unique, publishing it again is refused.
    '''
    class Runtime_Model(StrictBase):
        #: ``pixi`` (the environment of pixi.toml/pixi.lock of the package), ``python``, or
        #: ``apptainer`` (a container image; see mupif.modelpackage.RuntimeSpec)
        Type: Literal['pixi','python','apptainer']
        #: pixi environment name
        Environment: str='default'
        #: (apptainer) the image: docker://...@sha256:..., oras://...@sha256:..., https://... or file:///... (SIF)
        Image: str=''
        #: (apptainer) sha256 of the SIF file of an https:// or file:/// image
        ImageDigest: str=''
        #: (apptainer) the container gets the host's NVIDIA GPUs (servers need the host capability "gpu")
        Gpu: bool=False
        #: (apptainer) Python interpreter in the image
        Python: str='python3'
    ID: str
    Version: str
    #: the model class, ``module:Class``
    Entrypoint: str
    Runtime: Runtime_Model
    #: host capabilities the model needs (configured on execution servers)
    RequiresHost: List[str]=[]
    Description: str=''
    #: ``sha256:<hex>`` of the archive; execution servers verify downloads against it
    Digest: str
    #: the archive in GridFS (downloaded by GET /file/{GridFSID})
    GridFSID: str
    FileName: str=''
    #: size of the archive in bytes
    Size: int=0
    #: e-mail of the user who published it
    Publisher: str=''
    PublishedDate: Optional[datetime.datetime]=None


class WorkflowExecution_Model(MongoObj_Model):
    workflow: Optional[str]=None
    WorkflowID: str
    WorkflowVersion: int
    Status: ExecutionStatus_Literal='Created'
    CreatedDate: datetime.datetime
    SubmittedDate: datetime.datetime|None_FromEmptyStr=None # XXX: deema: '' allowed (instead of None)
    #: when a scheduler claimed the execution (Scheduled); see mupifDB.api.leases.claim
    ScheduledDate: datetime.datetime|None_FromEmptyStr=None
    StartDate: datetime.datetime|None_FromEmptyStr=None     # XXX: deema: '' allowed (instead of None)
    EndDate: datetime.datetime|None_FromEmptyStr=None       # XXX: deema: '' allowed (instead of None)
    ExecutionLog: Optional[str]=None
    RequestedBy: str
    UserIP: IPvAnyAddress|str='' # deema: '' as default
    Task_ID: Optional[str]=None
    label: str=''
    Attempts: int=0
    EDMMapping: List[EDMMapping_Model]=[]
    #: execution profile of the workflow to run with (index into Workflow_Model.ExecutionProfiles); negative: the default profile
    ExecutionProfileIndex: int=-1
    #: model name -> model server (registered name) the model was allocated on; set by the execution script once its models are allocated
    ModelServers: Dict[str,str]={}
    #: model name -> model package run by an execution server (ID, Version, Digest); set by the execution script once its models are allocated
    ModelPackages: Dict[str,ModelPackageRef_Model]={}
    # --- lease of the execution (several schedulers; see mupifDB.api.leases); written only by the lease operations
    #: scheduler holding the execution (Scheduled/Running), or which held it last
    SchedulerID: Optional[str]=None
    #: increased by every claim and takeover; (SchedulerID, LeaseEpoch) is the fencing token of writes
    LeaseEpoch: int=0
    #: until when the lease is valid (database time, UTC); None: not held
    LeaseExpires: Optional[datetime.datetime]=None
    #: process which took the execution over at its start
    LeaseInstance: Optional[str]=None
    #: the scheduler the execution was last taken over from (it was gone); None: never taken over
    LeaseTakenFrom: Optional[str]=None
    #: the execution is not claimed before this time (retry delay); None: at once
    NotBefore: Optional[datetime.datetime]=None
    #: consecutive retry delays (the next delay grows with it); reset by a final outcome
    Deferrals: int=0
    # these are only relevant while the execution being processed
    workflowURI: str|None=None
    loggerURI: str|None=None
    Inputs: str
    Outputs: str
    InputsData: Optional[List[IODataRecordItem_Model] | None]=None
    OutputsData: Optional[List[IODataRecordItem_Model] | None]=None
    canBeSubmitted: Optional[bool]=False

    def TEMP_getChildren(self) -> List[Tuple[str,DbRef_Model]]:
        return [(attr,DbRef_Model(where=where,id=id)) for where,id,attr in [('IOData',self.Inputs,'Inputs'),('IOData',self.Outputs,'Outputs'),('fs.files',self.ExecutionLog,'ExecutionLog')] if id is not None and id!='']





class SchedulerInstance_Model(pydantic.BaseModel):
    '''
    A scheduler registered in the database (collection ``Schedulers``; see mupifDB.api.leases): its
    identity is held by one process at a time, which renews its heartbeat.
    '''
    model_config = pydantic.ConfigDict(populate_by_name=True, extra='ignore')
    #: scheduler ID (configured; default: host name)
    id: str = Field(alias='_id')
    #: process holding the identity (UUID)
    Instance: Optional[str] = None
    Host: str = ''
    Pid: int = 0
    StartedAt: Optional[datetime.datetime] = None
    #: until when the scheduler counts as alive
    HeartbeatExpires: Optional[datetime.datetime] = None
    Draining: bool = False
    #: statistics sent with the heartbeat (counters of SchedulerStat)
    Stats: Dict[str, Any] = {}
    #: heartbeat not expired (computed by the API)
    Live: bool = False


#class ExecutionQuery_Model(StrictBase):
#    status: Optional[ExecutionStatus_Literal]=Field(None,alias='Status')
#    workflow_version: Optional[int]=Field(None,alias='WorkflowVersion')
#    workflow_id: Optional[str]=Field(None,alias='WorkflowID')
#    label: Optional[str]=None
#    num_limit: int=999999

class MupifDBStatus_Model(StrictBase):
    class Stat_Model(MongoObjBase_Model):
        'Persisted in the DB, so deriving from MongoObjBase_Model.'
        class SchedulerStat_Model(StrictBase):
            load:         float=0.
            processedTasks: int=0
            runningTasks:   int=0
            scheduledTasks: int=0
            #: executions waiting to run (database queue + taken by the scheduler, not started)
            waitingTasks:   int=0
            #: executions in the database queue (Pending)
            pendingTasks:   int=0
        scheduler: SchedulerStat_Model=SchedulerStat_Model()
    class ExecutionStatistics_Model(StrictBase):
        totalExecutions:    int=0
        finishedExecutions: int=0
        failedExecutions:   int=0
        createdExecutions:  int=0
        pendingExecutions:  int=0
        scheduledExecutions:int=0
        runningExecutions:  int=0

    mupifDBStatus: Literal['OK','Failed']
    schedulerStatus: Literal['OK','Failed']
    schedulerStat: Stat_Model.SchedulerStat_Model
    totalStat: ExecutionStatistics_Model


#{'mupifDBStatus': mupifDBStatus, 'schedulerStatus': schedulerStatus, 'totalStat': stat, 'schedulerStat': schedulerstat}
# {'mupifDBStatus': mupifDBStatus, 'schedulerStatus': schedulerStatus, 'totalStat': stat, 'schedulerStat': schedulerstat}


# ------------------------------
# API models

class PyObjectId(bson.objectid.ObjectId):
    """Custom type for MongoDB's ObjectId, compatible with Pydantic V2"""

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Callable[[Any], CoreSchema]) -> CoreSchema:
        """
        Pydantic V2 core schema generation for custom types.
        It defines validation and serialization logic.
        """
        # Validator function: Checks if input is a valid ObjectId (or can be converted)
        def validate_objectid(value: Any) -> bson.objectid.ObjectId:
            if isinstance(value, bson.objectid.ObjectId):
                return value
            
            if isinstance(value, str):
                try:
                    return bson.objectid.ObjectId(value)
                except InvalidId as e:
                    # Raise a PydanticCustomError for better error handling
                    raise PydanticCustomError('invalid_object_id', 'Invalid ObjectId value') from e
            
            raise PydanticCustomError('invalid_object_id', 'ObjectId must be a string or ObjectId instance')


        # Define the core schema
        # The schema uses:
        # 1. `before`: A custom function to validate and convert the input to an ObjectId object.
        # 2. `serialization`: Converts the ObjectId object back to a string for JSON/response.
        return core_schema.json_or_python_schema(
            python_schema=core_schema.no_info_before_validator_function(validate_objectid, core_schema.is_instance_schema(bson.objectid.ObjectId)),
            json_schema=core_schema.str_schema(),
            serialization=core_schema.to_string_ser_schema(),
        )

class User_Model(BaseModel):
    id: Optional[PyObjectId] = Field(alias="_id", default=None)
    mail: str
    name: str
    surname: str
    password: str
    rights_admin: bool = False
    
    class Config:
        arbitrary_types_allowed = True
        json_encoders = {bson.objectid.ObjectId: str} # Still works, but V2 handles it via the custom type now

class Settings_Model(MongoObj_Model):
    projectName: str=''
    projectLogoUrl: str=''
    webUrl: str=''

class Pagination_Model(StrictBase):
    page: int
    pageSize: int
    totalCount: int

# Usecases

class UsecaseEntityResponse(BaseModel):
    entity: UseCase_Model

class UsecaseCollectionResponse(BaseModel):
    collection: List[UseCase_Model]
    pagination: Pagination_Model

# Workflows

class WorkflowEntityResponse(BaseModel):
    entity: Workflow_Model

class WorkflowCollectionResponse(BaseModel):
    collection: List[Workflow_Model]
    pagination: Pagination_Model

# Executions

class ExecutionEntityResponse(BaseModel):
    entity: WorkflowExecution_Model

class ExecutionCollectionResponse(BaseModel):
    collection: List[WorkflowExecution_Model]
    pagination: Pagination_Model

class CreateNewExecutionEntityResponse(ExecutionEntityResponse):
    inserted_id: str

class ExecutionInputsCollectionResponse(BaseModel):
    collection: List[IODataRecordItem_Model]

class ExecutionOutputsCollectionResponse(BaseModel):
    collection: List[IODataRecordItem_Model]

# Users

class UserEntityResponse(BaseModel):
    entity: User_Model

class UserCollectionResponse(BaseModel):
    collection: List[User_Model]
    pagination: Pagination_Model

# EDM

class EDMEntityCollectionRecord(BaseModel):
    id: str
    createdDate: str | None
    executionId: str | None
    meta: Dict[str, Any]
    dbName: str
    edmEntityType: str

class EDMEntityCollectionResponse(BaseModel):
    collection: List[EDMEntityCollectionRecord]
    pagination: Pagination_Model

class IdsCollectionResponse(BaseModel):
    collection: List[str]
    pagination: Pagination_Model