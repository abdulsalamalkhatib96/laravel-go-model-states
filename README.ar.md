# Laravel Go Model States

مكتبة لإدارة دورة حياة الـModel باستخدام حالات وأوامر محددة النوع، مع تنفيذ
ذري داخل قاعدة البيانات، وحماية التزامن، وسجل للانتقالات، ومعالجة إعادة الطلب.

[English](README.md) · [تكامل Laravel Go](docs/laravel.md) ·
[ضمانات التنفيذ](docs/guarantees.md) · [التخزين](docs/sql-storage.md)

## ماذا تنفذ المكتبة؟

تعرّف الحالات مثل `pending` و`approved`، ثم تسجل الأوامر التي تسمح بالانتقال
بينها. عند تنفيذ أمر، تقرأ المكتبة السجل ضمن نطاقه، تتحقق من الصلاحية ورقم
الإصدار والشروط، ثم تحفظ الحالة والتغييرات المرتبطة وسجل العملية في المعاملة
نفسها. إعادة الطلب بالمفتاح نفسه تعيد نتيجته الأصلية دون إعادة الـHandler.

| الجزء | الوظيفة |
| --- | --- |
| Typed States / Actions | أنواع Go مستقلة ورموز ثابتة للتخزين |
| Transition Graph | تعريف الانتقالات والتحقق منها مرة عند الإقلاع |
| Guards | رفض بسبب قاعدة عمل مع فصل الخطأ التشغيلي |
| Authorization | دمج صلاحيات التطبيق، بما فيها قراءة History وإعادة النتائج |
| Handlers | بيانات محددة النوع وكتابات على الاتصال نفسه |
| Version + CAS | كشف التعارض وABA وحماية عدة حقول حالة بإصدار مشترك |
| History | سجل ذري مع ترقيم الصفحات حسب الإصدار |
| Idempotency | نتيجة محفوظة وقيد فريد يمنع التنفيذ المكرر |
| External Transactions | Savepoint ونتيجة معلقة حتى الـCommit الخارجي |
| Events / Outbox | إشعارات بعد الالتزام وإرسال موثوق قابل لإعادة المحاولة |
| Laravel Go | Package، Models، Queries، Validation، Migrations وأوامر تشخيص |

## التثبيت

النواة وSQL Adapters تحتاج Go 1.23 أو أحدث:

```bash
go get github.com/abdulsalamalkhatib96/laravel-go-model-states@v1.1.0
```

التكامل الأصلي يحتاج Go 1.27، ومثبت على `go.laravel.com v0.2.0`:

```bash
go get github.com/abdulsalamalkhatib96/laravel-go-model-states/laravel@v1.1.0
```

## تجربة مباشرة

```bash
git clone https://github.com/abdulsalamalkhatib96/laravel-go-model-states.git
cd laravel-go-model-states
go run ./examples/orders
go run ./examples/withdrawals
```

مثال Orders يعرض انتقالًا محفوظًا، ثم إعادة الطلب نفسه دون تكرار التنفيذ، ثم
قراءة سجل واحد. يستخدم Memory Adapter للتجربة؛ التطبيقات الفعلية تستخدم
SQL Store أو Laravel Store للحفظ الدائم.

للتطبيق الأصلي الكامل:

```bash
cd laravel
go run ./examples/orders
```

ولمثال Outbox الفعلي على SQLite:

```bash
cd integration
go run ./examples/outbox
```

## معنى النتائج

| النتيجة | معناها |
| --- | --- |
| `Committed` | المعاملة التي يملكها Executor انتهت بالالتزام |
| `Pending` | الأمر داخل معاملة خارجية لم تلتزم بعد |
| `Replayed: true` | استُرجعت النتيجة السابقة دون تنفيذ جديد |
| `ErrVersionConflict` | نسخة السجل تغيرت؛ يجب إعادة تقييم الأمر |
| `ErrIdempotencyConflict` | المفتاح أُعيد استخدامه بمدخلات دلالية مختلفة |
| `ErrOutcomeUnknown` | انقطع تأكيد الالتزام؛ تحقق بالـReceipt أو المفتاح نفسه |
| `AfterCommitError` | الحالة محفوظة، لكن إشعارًا بعد الالتزام فشل |

فشل إشعار بعد الـCommit لا يبرر تنفيذ الانتقال مجددًا. وخطأ الاتصال بمزود
الدفع لا يثبت أن العملية المالية فشلت. مثال Withdrawals يفصل الموافقة عن
الإرسال وعن التأكيد النهائي للدفع.

## ضمانات وحدود يجب معرفتها

- كل الكتابات المرتبطة بالانتقال تستخدم `Work.Tx`. الكتابة عبر Pool آخر
  تكون خارج ضمان المعاملة.
- جميع المسارات الأخرى التي تغير بيانات تعتمد عليها الشروط يجب أن تحترم
  الإصدار المشترك أو الأقفال المناسبة.
- الفاعل وTenant ID يأتيان من سياق موثوق. ترك `Authorize` فارغًا يعني أن
  التطبيق يتولى التحقق من الصلاحية مسبقًا.
- البيانات غير المعروفة أو الفارغة عند قراءة سجل موجود لا تتحول تلقائيًا
  إلى الحالة الابتدائية.
- الـHistory والـReceipts معزولان بحسب الـBinding الفعلي والـTenant والسجل
  وحقل الحالة؛ حتى تكرار اسم النوع بين جدولين لا يخلط نتائجهما.
- الإشعارات المحلية قد تضيع عند توقف العملية. استخدم Outbox للمتابعة التي
  تحتاج بقاءً دائمًا، واجعل المستهلك يتعامل مع تكرار Event ID.
- لا توجد إعادة تلقائية للـHandler ولا `RollbackState` لتغيير النص السابق
  دون تنفيذ التعويض التجاري الحقيقي.

## التوافق والاختبارات

يتضمن CI اختبارات النواة على Go 1.23 و1.26 و1.27، واختبارات فعلية لـSQLite
وPostgreSQL 17 وMySQL 8.4، وتكامل Laravel Go v0.2.0. نشر الوسمين `v1.1.0`
و`laravel/v1.1.0` مشروط بنجاح الفحوص كاملة.

تشمل السيناريوهات 100 محاولة متعارضة، و100 محاولة بالمفتاح نفسه، وABA،
وفشل Handler وHistory وOutbox، وتراجع المعاملة الخارجية، وفشل Listener،
وعزل Tenants والـBindings، وحماية Maps وSlices، وإلغاء Context، ومعالجة
نتيجة Commit غير المؤكدة. راجع [CI](https://github.com/abdulsalamalkhatib96/laravel-go-model-states/actions)
لدليل الإصدار المحدد.

## المستندات

- [دليل Laravel Go](docs/laravel.md).
- [عقود التنفيذ والتزامن](docs/guarantees.md).
- [التخزين والفهارس والمعاملات](docs/sql-storage.md).
- [Idempotency وOutbox والاحتفاظ](docs/events-and-idempotency.md).
- [ترحيل حقل Status موجود](docs/migration.md).
- [تغطية الخطة](docs/plan-coverage.md).
- [الخطة الأصلية المرفقة](docs/specification-ar.md).

يتوفر MongoDB Adapter بإصدار Beta مستقل، مع عدم دعم Savepoints. راجع [دليل MongoDB](docs/mongodb.md). تبقى Hierarchical Statecharts وSaga Engine وWorkflow Scheduler والواجهة الإدارية خارج النطاق. الترخيص MIT.
