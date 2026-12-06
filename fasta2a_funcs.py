"""مولّد تلقائياً — مكتبة fasta2a لـ APL.

مكتبة fasta2a للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية fasta2a، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

FASTA2A_FUNCS = {
    "فاستا_2_ا_ابليكاتيونس_فاست_A_2_A": "fasta2a.applications.FastA2A",
    "فاستا_2_ا_بروكير_بروكير": "fasta2a.broker.Broker",
    "فاستا_2_ا_بروكير_بروكير_ريسيف_تاسك_وبيراتيونس": "fasta2a.broker.Broker.receive_task_operations",
    "فاستا_2_ا_بروكير_بروكير_شغّل_تاسك": "fasta2a.broker.Broker.run_task",
    "فاستا_2_ا_بروكير_بروكير_كانسيل_تاسك": "fasta2a.broker.Broker.cancel_task",
    "فاستا_2_ا_بروكير_ين_ميموري_بروكير": "fasta2a.broker.InMemoryBroker",
    "فاستا_2_ا_بروكير_ين_ميموري_بروكير_ريسيف_تاسك_وبيراتيونس": "fasta2a.broker.InMemoryBroker.receive_task_operations",
    "فاستا_2_ا_بروكير_ين_ميموري_بروكير_شغّل_تاسك": "fasta2a.broker.InMemoryBroker.run_task",
    "فاستا_2_ا_بروكير_ين_ميموري_بروكير_كانسيل_تاسك": "fasta2a.broker.InMemoryBroker.cancel_task",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير": "fasta2a.task_manager.TaskManager",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير_احذف_تاسك_بوش_نوتيفيكاتيون_إعداد": "fasta2a.task_manager.TaskManager.delete_task_push_notification_config",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير_تدفق_ميساج": "fasta2a.task_manager.TaskManager.stream_message",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير_جلب_تاسك": "fasta2a.task_manager.TaskManager.get_task",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير_جلب_تاسك_بوش_نوتيفيكاتيون": "fasta2a.task_manager.TaskManager.get_task_push_notification",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير_ريسوبسكريب_تاسك": "fasta2a.task_manager.TaskManager.resubscribe_task",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير_سيند_ميساج": "fasta2a.task_manager.TaskManager.send_message",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير_ضبط_تاسك_بوش_نوتيفيكاتيون": "fasta2a.task_manager.TaskManager.set_task_push_notification",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير_قائمة_تاسك_بوش_نوتيفيكاتيون_كونفيجس": "fasta2a.task_manager.TaskManager.list_task_push_notification_configs",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير_قائمة_تاسكس": "fasta2a.task_manager.TaskManager.list_tasks",
    "فاستا_2_ا_تاسك_ماناجير_تاسك_ماناجير_كانسيل_تاسك": "fasta2a.task_manager.TaskManager.cancel_task",
    "فاستا_2_ا_جسونربك_ف_1_إلى_ف_1": "fasta2a.jsonrpc_v1.to_v1",
    "فاستا_2_ا_جسونربك_ف_1_إلى_ف_1_جسون": "fasta2a.jsonrpc_v1.to_v1_json",
    "فاستا_2_ا_جسونربك_ف_1_إلى_ف_1_س": "fasta2a.jsonrpc_v1.to_v1_sse",
    "فاستا_2_ا_جسونربك_ف_1_فروم_ف_1_ريكويست": "fasta2a.jsonrpc_v1.from_v1_request",
    "فاستا_2_ا_ستشيما_O_اوث_2_سيكوريتي_ستشيم": "fasta2a.schema.OAuth2SecurityScheme",
    "فاستا_2_ا_ستشيما_O_اوث_فلوس": "fasta2a.schema.OAuthFlows",
    "فاستا_2_ا_ستشيما_ابي_مفتاح_سيكوريتي_ستشيم": "fasta2a.schema.ApiKeySecurityScheme",
    "فاستا_2_ا_ستشيما_اجينت_بروفيدير": "fasta2a.schema.AgentProvider",
    "فاستا_2_ا_ستشيما_اجينت_كابابيليتيس": "fasta2a.schema.AgentCapabilities",
    "فاستا_2_ا_ستشيما_اجينت_كارد": "fasta2a.schema.AgentCard",
    "فاستا_2_ا_ستشيما_اجينت_كارد_سيجناتور": "fasta2a.schema.AgentCardSignature",
    "فاستا_2_ا_ستشيما_اجينت_يكستينسيون": "fasta2a.schema.AgentExtension",
    "فاستا_2_ا_ستشيما_اجينت_ينتيرفاك": "fasta2a.schema.AgentInterface",
    "فاستا_2_ا_ستشيما_احذف_تاسك_بوش_نوتيفيكاتيون_إعداد_بارامس": "fasta2a.schema.DeleteTaskPushNotificationConfigParams",
    "فاستا_2_ا_ستشيما_ارتيفاكت": "fasta2a.schema.Artifact",
    "فاستا_2_ا_ستشيما_افتح_يد_كونيكت_سيكوريتي_ستشيم": "fasta2a.schema.OpenIdConnectSecurityScheme",
    "فاستا_2_ا_ستشيما_اوثوريزاتيون_كود_O_اوث_فلو": "fasta2a.schema.AuthorizationCodeOAuthFlow",
    "فاستا_2_ا_ستشيما_اوثينتيكاتيون_معلومات": "fasta2a.schema.AuthenticationInfo",
    "فاستا_2_ا_ستشيما_باسورد_O_اوث_فلو": "fasta2a.schema.PasswordOAuthFlow",
    "فاستا_2_ا_ستشيما_تاسك": "fasta2a.schema.Task",
    "فاستا_2_ا_ستشيما_تاسك_ارتيفاكت_حدّث_يفينت": "fasta2a.schema.TaskArtifactUpdateEvent",
    "فاستا_2_ا_ستشيما_تاسك_بوش_نوتيفيكاتيون_إعداد": "fasta2a.schema.TaskPushNotificationConfig",
    "فاستا_2_ا_ستشيما_تاسك_ستاتوس": "fasta2a.schema.TaskStatus",
    "فاستا_2_ا_ستشيما_تاسك_ستاتوس_حدّث_يفينت": "fasta2a.schema.TaskStatusUpdateEvent",
    "فاستا_2_ا_ستشيما_تاسك_سيند_بارامس": "fasta2a.schema.TaskSendParams",
    "فاستا_2_ا_ستشيما_تاسك_كويري_بارامس": "fasta2a.schema.TaskQueryParams",
    "فاستا_2_ا_ستشيما_تاسك_يد_بارامس": "fasta2a.schema.TaskIdParams",
    "فاستا_2_ا_ستشيما_تدفق_ريسبونس": "fasta2a.schema.StreamResponse",
    "فاستا_2_ا_ستشيما_جزء": "fasta2a.schema.Part",
    "فاستا_2_ا_ستشيما_جسونربك_خطأ": "fasta2a.schema.JSONRPCError",
    "فاستا_2_ا_ستشيما_جسونربك_ريسبونس": "fasta2a.schema.JSONRPCResponse",
    "فاستا_2_ا_ستشيما_جسونربك_ريكويست": "fasta2a.schema.JSONRPCRequest",
    "فاستا_2_ا_ستشيما_جسونربك_ميساج": "fasta2a.schema.JSONRPCMessage",
    "فاستا_2_ا_ستشيما_جلب_تاسك_بوش_نوتيفيكاتيون_إعداد_بارامس": "fasta2a.schema.GetTaskPushNotificationConfigParams",
    "فاستا_2_ا_ستشيما_ديفيك_كود_O_اوث_فلو": "fasta2a.schema.DeviceCodeOAuthFlow",
    "فاستا_2_ا_ستشيما_سكيل": "fasta2a.schema.Skill",
    "فاستا_2_ا_ستشيما_سيكوريتي_ريكويريمينت": "fasta2a.schema.SecurityRequirement",
    "فاستا_2_ا_ستشيما_سيكوريتي_ستشيم": "fasta2a.schema.SecurityScheme",
    "فاستا_2_ا_ستشيما_سيند_ميساج_نتيجة": "fasta2a.schema.SendMessageResult",
    "فاستا_2_ا_ستشيما_قائمة_تاسك_بوش_نوتيفيكاتيون_إعداد_بارامس": "fasta2a.schema.ListTaskPushNotificationConfigParams",
    "فاستا_2_ا_ستشيما_قائمة_تاسك_بوش_نوتيفيكاتيون_إعداد_نتيجة": "fasta2a.schema.ListTaskPushNotificationConfigResult",
    "فاستا_2_ا_ستشيما_قائمة_تاسكس_بارامس": "fasta2a.schema.ListTasksParams",
    "فاستا_2_ا_ستشيما_قائمة_تاسكس_نتيجة": "fasta2a.schema.ListTasksResult",
    "فاستا_2_ا_ستشيما_كلينت_كريدينتيالس_O_اوث_فلو": "fasta2a.schema.ClientCredentialsOAuthFlow",
    "فاستا_2_ا_ستشيما_موتوال_تلس_سيكوريتي_ستشيم": "fasta2a.schema.MutualTlsSecurityScheme",
    "فاستا_2_ا_ستشيما_ميساج": "fasta2a.schema.Message",
    "فاستا_2_ا_ستشيما_ميساج_سيند_بارامس": "fasta2a.schema.MessageSendParams",
    "فاستا_2_ا_ستشيما_ميساج_سيند_كونفيجوراتيون": "fasta2a.schema.MessageSendConfiguration",
    "فاستا_2_ا_ستشيما_هتب_سيكوريتي_ستشيم": "fasta2a.schema.HttpSecurityScheme",
    "فاستا_2_ا_ستشيما_يمبليسيت_O_اوث_فلو": "fasta2a.schema.ImplicitOAuthFlow",
    "فاستا_2_ا_ستوراج_ستوراج": "fasta2a.storage.Storage",
    "فاستا_2_ا_ستوراج_ستوراج_حدّث_تاسك": "fasta2a.storage.Storage.update_task",
    "فاستا_2_ا_ستوراج_ستوراج_حدّث_كونتيكست": "fasta2a.storage.Storage.update_context",
    "فاستا_2_ا_ستوراج_ستوراج_حمّل_تاسك": "fasta2a.storage.Storage.load_task",
    "فاستا_2_ا_ستوراج_ستوراج_حمّل_كونتيكست": "fasta2a.storage.Storage.load_context",
    "فاستا_2_ا_ستوراج_ستوراج_سوبميت_تاسك": "fasta2a.storage.Storage.submit_task",
    "فاستا_2_ا_ستوراج_ين_ميموري_ستوراج": "fasta2a.storage.InMemoryStorage",
    "فاستا_2_ا_ستوراج_ين_ميموري_ستوراج_حدّث_تاسك": "fasta2a.storage.InMemoryStorage.update_task",
    "فاستا_2_ا_ستوراج_ين_ميموري_ستوراج_حدّث_كونتيكست": "fasta2a.storage.InMemoryStorage.update_context",
    "فاستا_2_ا_ستوراج_ين_ميموري_ستوراج_حمّل_تاسك": "fasta2a.storage.InMemoryStorage.load_task",
    "فاستا_2_ا_ستوراج_ين_ميموري_ستوراج_حمّل_كونتيكست": "fasta2a.storage.InMemoryStorage.load_context",
    "فاستا_2_ا_ستوراج_ين_ميموري_ستوراج_سوبميت_تاسك": "fasta2a.storage.InMemoryStorage.submit_task",
    "فاستا_2_ا_كلينت_A_2_A_كلينت": "fasta2a.client.A2AClient",
    "فاستا_2_ا_كلينت_A_2_A_كلينت_تدفق_ميساج": "fasta2a.client.A2AClient.stream_message",
    "فاستا_2_ا_كلينت_A_2_A_كلينت_جلب_تاسك": "fasta2a.client.A2AClient.get_task",
    "فاستا_2_ا_كلينت_A_2_A_كلينت_سيند_ميساج": "fasta2a.client.A2AClient.send_message",
    "فاستا_2_ا_كلينت_ونيكسبيكتيد_ريسبونس_خطأ": "fasta2a.client.UnexpectedResponseError",
    "فاستا_2_ا_وركير_وركير": "fasta2a.worker.Worker",
    "فاستا_2_ا_وركير_وركير_بوبليش_ارتيفاكت": "fasta2a.worker.Worker.publish_artifact",
    "فاستا_2_ا_وركير_وركير_بوبليش_ستاتوس": "fasta2a.worker.Worker.publish_status",
    "فاستا_2_ا_وركير_وركير_بويلد_ارتيفاكتس": "fasta2a.worker.Worker.build_artifacts",
    "فاستا_2_ا_وركير_وركير_بويلد_ميساج_هيستوري": "fasta2a.worker.Worker.build_message_history",
    "فاستا_2_ا_وركير_وركير_شغّل": "fasta2a.worker.Worker.run",
    "فاستا_2_ا_وركير_وركير_شغّل_تاسك": "fasta2a.worker.Worker.run_task",
    "فاستا_2_ا_وركير_وركير_كانسيل_تاسك": "fasta2a.worker.Worker.cancel_task",
    "فاستا_2_ا_يفينت_بوس_يفينت_بوس": "fasta2a.event_bus.EventBus",
    "فاستا_2_ا_يفينت_بوس_يفينت_بوس_أغلق": "fasta2a.event_bus.EventBus.close",
    "فاستا_2_ا_يفينت_بوس_يفينت_بوس_سوبسكريب": "fasta2a.event_bus.EventBus.subscribe",
    "فاستا_2_ا_يفينت_بوس_يفينت_بوس_يميت": "fasta2a.event_bus.EventBus.emit",
    "فاستا_2_ا_يفينت_بوس_ين_ميموري_يفينت_بوس": "fasta2a.event_bus.InMemoryEventBus",
    "فاستا_2_ا_يفينت_بوس_ين_ميموري_يفينت_بوس_أغلق": "fasta2a.event_bus.InMemoryEventBus.close",
    "فاستا_2_ا_يفينت_بوس_ين_ميموري_يفينت_بوس_سوبسكريب": "fasta2a.event_bus.InMemoryEventBus.subscribe",
    "فاستا_2_ا_يفينت_بوس_ين_ميموري_يفينت_بوس_يميت": "fasta2a.event_bus.InMemoryEventBus.emit",
    "فاستا_2_ا_يكستينسيونس_اكتيفاتيد_يكستينسيونس": "fasta2a.extensions.activated_extensions",
    "فاستا_2_ا_يكستينسيونس_بارس_يكستينسيونس_هيدير": "fasta2a.extensions.parse_extensions_header",
    "فاستا_2_ا_يكستينسيونس_سيليكت_اكتيفاتيد_يكستينسيونس": "fasta2a.extensions.select_activated_extensions",
    "فاستا_2_ا_يكستينسيونس_فورمات_يكستينسيونس_هيدير": "fasta2a.extensions.format_extensions_header",
    "فاستا_2_ا_يكستينسيونس_ميسينج_ريكويريد_يكستينسيونس": "fasta2a.extensions.missing_required_extensions",
}

FASTA2A_CONSTS = {
    "فاستا_2_ا_A2A_يكستينسيونس_هيدير": "fasta2a.A2A_EXTENSIONS_HEADER",
    "فاستا_2_ا_ابليكاتيونس_A2A_يكستينسيونس_هيدير": "fasta2a.applications.A2A_EXTENSIONS_HEADER",
    "فاستا_2_ا_ابليكاتيونس_اكتيفاتيد_يكستينسيونس_KEY": "fasta2a.applications.ACTIVATED_EXTENSIONS_KEY",
    "فاستا_2_ا_وركير_TYPE_تشيكينج": "fasta2a.worker.TYPE_CHECKING",
    "فاستا_2_ا_يكستينسيونس_A2A_يكستينسيونس_هيدير": "fasta2a.extensions.A2A_EXTENSIONS_HEADER",
    "فاستا_2_ا_يكستينسيونس_اكتيفاتيد_يكستينسيونس_KEY": "fasta2a.extensions.ACTIVATED_EXTENSIONS_KEY",
}

IMPORT_MODULES = ['fasta2a', 'fasta2a.applications', 'fasta2a.broker', 'fasta2a.client', 'fasta2a.event_bus', 'fasta2a.extensions', 'fasta2a.jsonrpc_v1', 'fasta2a.schema', 'fasta2a.storage', 'fasta2a.task_manager', 'fasta2a.worker']
IMPORT_CHECK = r"(?<![\w.])(?:fasta2a)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

FASTA2A_HELP = [
    "# fasta2a - مكتبة fasta2a للغة APL",
]

_FASTA2A_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _fasta2a_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in FASTA2A_CONSTS:
        return FASTA2A_CONSTS[word]
    if word in FASTA2A_FUNCS:
        return FASTA2A_FUNCS[word] + (open_paren or "")
    return match.group(0)


def FASTA2A_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _FASTA2A_TOKEN.sub(_fasta2a_replace, text)
