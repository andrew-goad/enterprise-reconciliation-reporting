/* Enterprise Reconciliation Reporting | Andrew R. Goad
   Native SAS 9.4 candidate for independent qualification.
   Review edits are recorded in NATIVE_SAS_CANDIDATE.md. Include this file once.
   Read DRR_STATUS after each invocation. Use a dedicated, versioned output library. */
%macro DATASET_RECONCILIATION_REPORT(
    /*==============================*/
    /* REQUIRED INPUTS              */
    /*==============================*/
    dA= /* libref.dataset for A, e.g., WORK.A */,
    dB= /* libref.dataset for B, e.g., WORK.B */,
    keys= /* space-separated key variables, e.g., loan_id customer_id */,

    /*==============================*/
    /* OUTPUT LIBRARY               */
    /*==============================*/
    outlib=work,

    /*==============================*/
    /* VAR-CONFIG (per-variable)    */
    /*==============================*/
    var_config= /* optional dataset of overrides/tolerances/exclusions */,

    /*==============================*/
    /* BEHAVIOR / CONTROLS          */
    /*==============================*/
    check_keys_unique=YES,        /* legacy flag; valid pairing always requires unique, complete keys */
    add_numeric_deltas=YES,       /* include absolute & relative deltas (when applicable) in value diffs */
    longvals_enable=YES,      
    /* sidecar with full text when truncated in final report */
    value_len_max=200,            /* display length (bytes) used for valueA/valueB in final report */
    respect_exclusions_tests12=YES,/* remove excluded variables early from Type/Value diffs (Tests 1&2) */
    add_wide_view=YES,            /* pivot VALUE_DIFF rows by key to side-by-side comparison */
    wide_max_items=10,            /* cap WIDE to top-N variables by chosen metric */
    wide_rank_metric=DIFF_RATE,   /* rank metric for WIDE selection: DIFF_RATE or N_KEYS_DIFFER */
    keys_only_method=MERGE,       /* KEYS-only presence method: MERGE (default; simple & transparent) */

    /*==============================*/
    /* CSV EXPORT                   */
    /*==============================*/
    export_csv=NO,                /* set to YES to write CSVs */
    csv_dir=,                     /* target directory; defaults to WORK if not provided */
    csv_auto_guard=YES,           /* guard: sample-only if row count too large */
    csv_max_rows=1000000,         /* guard threshold */
    csv_sample_on_guard=YES,       /* if guarded, export a sample subset rather than full data */
    csv_sample_include_typefmt=YES /* include TYPE/FORMAT diffs in sample CSVs */
);
%global DRR_STATUS DRR_MESSAGE DRR_RUN_ID;
%let DRR_RUN_ID=;
%local _dsA _dsB _keys_clean _keys_comma _keys_label _select_keys_a _on_keys_eq
       _keys_present_pred _k_i _k _bad _stage _folder _runtoken _i _side _dups
       _n_matched _nrows _nwide _n _csv_path _scope _rc _uuid _msg _target
       _nA _nB _nkeys_all _vd_n _fr_for_csv _flags _effective_count;
%let DRR_STATUS=REJECTED;
%let DRR_MESSAGE=Input or session preflight failed. See the SAS log.;
%let _stage=;
%let _folder=;
%let _dsA=&dA;
%let _dsB=&dB;
%let _bad=0;
%let _flags=check_keys_unique add_numeric_deltas longvals_enable respect_exclusions_tests12
            add_wide_view export_csv csv_auto_guard csv_sample_on_guard csv_sample_include_typefmt;

%if &syscc>4 %then %goto _exit;
data _null_;
    length keylist seen $32767 key $32 ref column $64 policycols $240 flags $500
           outref flag $32 _path csvpath $1024 message $260 reserved $1200;
    length id1 id2 cid 8 tempref $8;
    message=''; id1=0; id2=0; cid=0;
    outref=strip(symget('outlib'));
    if lengthn(outref)>8 or not nvalid(outref,'V7') or libref(outref) ne 0 then
        message='Assign a valid output libref (1-8 characters) before running.';
    do j=1 to 3 while (missing(message));
        if j=1 then ref=strip(symget('dA'));
        if j=2 then ref=strip(symget('dB'));
        if j=3 then ref=strip(symget('var_config'));
        if j=3 and missing(ref) then leave;
        if not prxmatch('/^([A-Za-z_][A-Za-z0-9_]{0,7}\.)?[A-Za-z_][A-Za-z0-9_]{0,31}$/',strip(ref))
            then do; message='Inputs must be one- or two-level V7 SAS dataset names.'; leave; end;
        ds=open(ref,'I');
        if ds=0 then do; message=cats('Cannot open input or policy ',ref); leave; end;
        if j=1 then id1=ds; if j=2 then id2=ds; if j=3 then cid=ds;
        /* A caller can assign two librefs to the same underlying library. */
        if upcase(pathname(attrc(ds,'LIB')))=upcase(pathname(outref)) and
           substr(upcase(attrc(ds,'MEM')),1,6)='RECON_' then
            message='Input/policy shares the output library and a reserved RECON_ member name.';
        do m=1 to attrn(ds,'NVARS') while(missing(message));
            if not nvalid(varname(ds,m),'V7') then message='Inputs require V7 column names.';
        end;
    end;
    keylist=compbl(strip(symget('keys')));
    if lengthn(keylist)>1024 then message='Composite key list exceeds 1024 bytes.';
    reserved='CATEGORY ITEM VALUEA VALUEB VALUEA_C VALUEB_C TYPE NOTES NAME UPCASE_NAME SEVERITY_RANK RAW_A RAW_B _NAME_ _LABEL_ COL1 STEM LENGTHA LENGTHB FMTA_NORM FMTB_NORM TYPEA TYPEB INA INB _A _B _CLS _NTOL _PTOL _DTOL _TTOL _DTDAYS ISDIFF _ABSDIFF _REL DELTA_ABS DELTA_PCT VAR_NAME CLASS_OVERRIDE NUM_TOL DATE_TOL_DAYS TIME_TOL_SECS DATETIME_TOL_SECS CHAR_TRIM CHAR_UPPER EXCLUDE_FROM_REPORT DELTA_PCT_TOL N N_VALUE_DIFFS';
    if missing(keylist) then message='Provide one or more space-separated business keys.';
    do j=1 to countw(keylist,' ') while(missing(message));
        if lengthn(scan(keylist,j,' '))>32 then do; message='Key name exceeds 32 characters.'; leave; end;
        key=upcase(scan(keylist,j,' '));
        if not nvalid(key,'V7') or findw(seen,strip(key),' ') or findw(reserved,strip(key),' ') then do;
            message=cats('Invalid, repeated or reserved output key ',key); leave;
        end;
        a=varnum(id1,key); b=varnum(id2,key);
        if a=0 or b=0 then do; message=cats('Key missing from one or both inputs ',key); leave; end;
        if vartype(id1,a) ne vartype(id2,b) or varlen(id1,a) ne varlen(id2,b) then
            message=cats('Key type/length differs between sources ',key);
        seen=catx(' ',seen,key);
    end;
    if cid>0 and missing(message) then do;
        policycols='VAR_NAME CLASS_OVERRIDE CHAR_TRIM CHAR_UPPER EXCLUDE_FROM_REPORT NUM_TOL DATE_TOL_DAYS TIME_TOL_SECS DATETIME_TOL_SECS DELTA_PCT_TOL';
        do j=1 to countw(policycols);
            column=scan(policycols,j); m=varnum(cid,column);
            if m=0 then do; message=cats('Policy missing required column ',column); leave; end;
            if (j<=5 and vartype(cid,m) ne 'C') or (j>5 and vartype(cid,m) ne 'N') then do;
                message=cats('Wrong policy column type ',column); leave;
            end;
        end;
    end;
    if id1>0 then rc=close(id1); if id2>0 then rc=close(id2); if cid>0 then rc=close(cid);
    if missing(message) then do;
        flags=symget('_flags');
        do j=1 to countw(flags);
            flag=scan(flags,j); if upcase(strip(symget(flag))) not in ('YES','NO') then
                message=cats('Expected YES or NO for ',flag);
        end;
        if upcase(symget('keys_only_method')) ne 'MERGE' then message='keys_only_method supports MERGE.';
        if upcase(symget('wide_rank_metric')) not in ('DIFF_RATE','N_KEYS_DIFFER') then message='Unsupported wide_rank_metric.';
        do j=1 to 3;
            flag=scan('value_len_max wide_max_items csv_max_rows',j,' ');
            if not prxmatch('/^[0-9]+$/',strip(symget(flag))) then message=cats('Expected positive integer for ',flag);
            else if input(symget(flag),best32.)<1 then message=cats('Expected positive integer for ',flag);
        end;
        if input(symget('value_len_max'),??best32.)>200 then message='value_len_max permits 1-200 display bytes.';
        if upcase(symget('export_csv'))='YES' then do;
            csvpath=dequote(strip(symget('csv_dir'))); if missing(csvpath) then csvpath=pathname('WORK');
            tempref=' '; rc=filename(tempref,csvpath);
            if rc ne 0 then message='Cannot assign CSV folder.';
            else do;
                did=dopen(tempref); if did=0 then message='Create the CSV folder before export.';
                else rc=dclose(did);
                rc=filename(tempref);
            end;
            call symputx('_csv_path',csvpath,'L');
        end;
    end;
    if not missing(message) then do;
        put 'WARNING: (DRR) Rejected before reporting. ' message;
        call symputx('_bad',1,'L'); call symputx('DRR_MESSAGE',message,'G');
    end;
    call symputx('_keys_clean',seen,'L');
run;
%if &_bad or &syserr>4 %then %goto _exit;
%let _keys_comma=%sysfunc(tranwrd(&_keys_clean,%str( ),%str(, )));
%let _keys_label=&_keys_clean;

/* Give each run its own physical scratch space. Rejected source/configuration
   never overwrites the last completed decision tables. */
%let _uuid=%sysfunc(compress(%sysfunc(uuidgen()),-));
%let _runtoken=&_uuid;
%let _stage=_r%substr(&_uuid,1,6);
%if %sysfunc(libref(&_stage))=0 %then %do;
    %let _stage=; %let DRR_MESSAGE=Temporary library name collision. Retry.; %goto _exit;
%end;
%let _folder=%sysfunc(dcreate(drr_&_uuid,%sysfunc(pathname(work))));
%if not %length(%superq(_folder)) %then %do;
    %let _stage=; %let DRR_MESSAGE=Unable to create temporary staging folder.; %goto _exit;
%end;
libname &_stage "&_folder";
%if %sysfunc(libref(&_stage)) ne 0 %then %do; %let _stage=; %goto _exit; %end;

/* No duplicate or incomplete key can participate in a one-to-one comparison.
   This check protects pairing even when the optional verbose diagnostic is off. */
%do _i=1 %to 2;
    %let _side=%scan(A B,&_i);
    proc sort data=&&_ds&_side(keep=&_keys_clean) out=&_stage.._keys&_side
        nodupkey dupout=&_stage.._dups&_side;
        by &_keys_clean;
    run;
    proc sql noprint;
        select count(*) into :_dups trimmed from &_stage.._dups&_side;
        select count(*) into :_n trimmed from &_stage.._keys&_side
        where cmiss(&_keys_comma)>0;
        select count(*) into :_n&_side trimmed from &_stage.._keys&_side;
    quit;
    %if &syscc>4 or &_dups>0 or &_n>0 %then %do;
        %let DRR_MESSAGE=Source &_side has &_dups excess duplicate rows and &_n incomplete unique keys. Check input grain.;
        %put WARNING: (DRR) &DRR_MESSAGE;
        %goto _exit;
    %end;
    data &_stage..RECON_DUPLICATE_KEYS_&_side;
        if 0 then set &&_ds&_side(keep=&_keys_clean);
        length n 8; stop;
    run;
%end;
data &_stage.._matched;
    merge &_stage.._keysA(in=inA) &_stage.._keysB(in=inB);
    by &_keys_clean;
    if inA and inB;
run;
proc sql noprint;
    select count(*) into :_n_matched trimmed from &_stage.._matched;
quit;
/*------------------------------------------------------------------*/
/* Dataset metadata (PROC CONTENTS on A and B)                      */
/* - we capture name/type/format to compare                         */
/* - then normalize names to UPPERCASE for join                     */
/*------------------------------------------------------------------*/
proc contents data=&_dsA out=&_stage.._CA(keep=name type length format formatl formatd) noprint;
run;

proc contents data=&_dsB out=&_stage.._CB(keep=name type length format formatl formatd) noprint;
run;

data &_stage.._CA;
    set &_stage.._CA;
    length upcase_name $32;             /* consistent length avoids mismatch in later joins */
    upcase_name=upcase(name);
run;

data &_stage.._CB;
    set &_stage.._CB;
    length upcase_name $32;
    upcase_name=upcase(name);
run;

/*------------------------------------------------------------------*/
/* Build normalized VAR_CONFIG (optional, may be empty)             */
/* - we keep only what's needed and uppercase flags                 */
/*------------------------------------------------------------------*/
%local _has_vc;
%let _has_vc=0;

%if %length(%superq(var_config)) %then %let _has_vc=1;

%if &_has_vc %then %do;
    data &_stage.._VARCFG;
        set &var_config;
        length upcase_name $32;
        upcase_name = upcase(strip(var_name));
        /* normalize textual flags so comparisons are robust */
        class_override       = upcase(coalescec(class_override, ''));
        char_trim            = upcase(coalescec(char_trim, 'NO'));
        char_upper           = upcase(coalescec(char_upper, 'NO'));
        exclude_from_report  = upcase(coalescec(exclude_from_report, 'NO'));
    run;
    /* guard: row-count visibility for users (log becomes a teaching aid) */
    %local _vc_n; %let _vc_n=.;
    proc sql noprint;
        select count(*) into :_vc_n trimmed from &_stage.._VARCFG;
    quit;

    %if %sysfunc(inputn(&_vc_n, best.)) < 1 %then %do;
        %put WARNING: (DRR) VAR_CONFIG has 0 rows - tolerances/flags will be defaults.;
    %end;
%end;
%else %do;
    /* Build an empty VARCFG shell that still has all referenced columns */
    data &_stage.._VARCFG;
        length upcase_name $32
               class_override $10
               char_trim $3 char_upper $3
               exclude_from_report $3;
        length num_tol date_tol_days time_tol_secs datetime_tol_secs delta_pct_tol 8;
        /* No rows on purpose; columns exist so downstream SELECT/WHERE work cleanly */
        stop;
    run;
%end;

/* Policy typos, duplicate rows and classes inconsistent with source type can
   silently change reported findings. Never downgrade a bad policy to defaults. */
%if &_has_vc %then %do;
    proc sql noprint;
        select count(*)-count(distinct upcase_name) into :_bad trimmed from &_stage.._VARCFG;
        select count(*) into :_n trimmed from &_stage.._VARCFG v
        left join &_stage.._CA a on v.upcase_name=a.upcase_name
        left join &_stage.._CB b on v.upcase_name=b.upcase_name
        where missing(v.upcase_name) or lengthn(strip(v.var_name))>32
           or (missing(a.upcase_name) and missing(b.upcase_name))
           or v.class_override not in ('','CHAR','NUMERIC','DATE','TIME','DATETIME')
           or (v.class_override='CHAR' and coalesce(a.type,b.type) ne 2)
           or (v.class_override in ('NUMERIC','DATE','TIME','DATETIME') and coalesce(a.type,b.type) ne 1)
           or v.char_trim not in ('YES','NO') or v.char_upper not in ('YES','NO')
           or v.exclude_from_report not in ('YES','NO')
           or min(v.num_tol,v.date_tol_days,v.time_tol_secs,v.datetime_tol_secs,v.delta_pct_tol)<0
              and not missing(min(v.num_tol,v.date_tol_days,v.time_tol_secs,v.datetime_tol_secs,v.delta_pct_tol));
    quit;
    %if &syscc>4 or &_bad or &_n %then %do;
        %let DRR_MESSAGE=Duplicate, unknown or invalid field policy. Check source types and parameters.;
        %put WARNING: (DRR) &DRR_MESSAGE; %goto _exit;
    %end;
%end;
/*------------------------------------------------------------------*/
/* Variables present only in one side (A-only vs B-only)            */
/* - FULL JOIN on upcase_name, then choose the sides                */
/*------------------------------------------------------------------*/
proc sql noprint;
    create table &_stage..RECON_VARS_ONLY_IN_ONE as
    select coalescec(a.upcase_name,b.upcase_name) as name length=32,
           case when a.upcase_name is not null and b.upcase_name is null then 'A_ONLY'
                when a.upcase_name is null and b.upcase_name is not null then 'B_ONLY'
                else 'BOTH' end as side
    from &_stage.._CA a
    full join &_stage.._CB b
    on a.upcase_name=b.upcase_name
    where calculated side in ('A_ONLY','B_ONLY')
    order by name;
quit;

/*------------------------------------------------------------------*/
/* TYPE / FORMAT differences on common variables                    */
/* - INNER JOIN on upcase_name between A and B                      */
/* - compare type and normalized format strings                     */
/*------------------------------------------------------------------*/
proc sql noprint;
    create table &_stage..RECON_TYPE_FORMAT_DIFFS as
    select a.upcase_name as name,
           a.type as typeA, b.type as typeB, a.length as lengthA, b.length as lengthB,
           /* normalized format string: format + width/decimals when present */
           cats(coalescec(a.format,''),
                case when a.formatl>0 then cats('.',a.formatl) else '' end,
                case when a.formatd>0 then cats('.',a.formatd) else '' end) as fmtA_norm,
           cats(coalescec(b.format,''),
                case when b.formatl>0 then cats('.',b.formatl) else '' end,
                case when b.formatd>0 then cats('.',b.formatd) else '' end) as fmtB_norm
    from &_stage.._CA a
    inner join &_stage.._CB b
      on a.upcase_name=b.upcase_name
    where a.type ne b.type or a.length ne b.length
       or cats(coalescec(a.format,''),a.formatl,a.formatd)
       ne cats(coalescec(b.format,''),b.formatl,b.formatd)
    order by name;
quit;

/*------------------------------------------------------------------*/
/* KEYS-only presence (A xor B)                                     */
/* - default method: MERGE (simple, stable)                         */
/* - results go to RECON_KEYS_ONLY_IN_ONE                           */
/*------------------------------------------------------------------*/
    /* distinct keys from A and B to avoid false duplicates on merge */
    proc sort data=&_dsA out=&_stage.._A_keys(keep=&_keys_clean) nodupkey;
    by &_keys_clean; run;
    proc sort data=&_dsB out=&_stage.._B_keys(keep=&_keys_clean) nodupkey; by &_keys_clean; run;

    data &_stage..RECON_KEYS_ONLY_IN_ONE;
        length category $24 item $32 valueA valueB $200 type $10 notes $200;
        merge &_stage.._A_keys(in=ina) &_stage.._B_keys(in=inb);
        by &_keys_clean;
        if (ina ne inb);                       /* xor: present on one side only */
        category='KEY_ONLY_IN_ONE';
        item=''; valueA=''; valueB=''; type='';
        if ina and not inb then notes='Key only in A';
        else if inb and not ina then notes='Key only in B';
        else notes='';
        output;
    run;
/*------------------------------------------------------------------*/
/* Build a list of COMMON NUMERIC and COMMON CHARACTER variables    */
/* - We exclude key variables so Test 2 focuses on non-key fields   */
/*------------------------------------------------------------------*/
/* materialize the key names (UPPER) for exclusion joins */
data &_stage.._KEYS_LIST;
    length name $32;
    %let _k_i=1;
    %do %while(%length(%scan(&_keys_clean,&_k_i,%str( ))));
        name=upcase("%scan(&_keys_clean,&_k_i,%str( ))");
        output;
        %let _k_i=%eval(&_k_i+1);
    %end;
    stop;
run;

/* COMMON NUMERIC vars present in both A and B (excluding keys) */
proc sql noprint;
    create table &_stage.._COMMON_NUM as
    select c.name
    from (
        select a.upcase_name as name
        from &_stage.._CA a inner join &_stage.._CB b
          on a.upcase_name=b.upcase_name
        where a.type=1 and b.type=1             /* 1 = numeric in SAS dictionary */
    ) c
    left join &_stage.._KEYS_LIST k on c.name=k.name
    where k.name is null
    order by c.name;

/* COMMON CHARACTER vars present in both A and B (excluding keys) */
    create table &_stage.._COMMON_CHAR as
    select c.name
    from (
        select a.upcase_name as name
        from &_stage.._CA a inner join &_stage.._CB b
          on a.upcase_name=b.upcase_name
        where a.type=2 and b.type=2             /* 2 = character */
    ) c
    left join &_stage.._KEYS_LIST k on c.name=k.name
    where k.name is null
    order by c.name;
quit;


%if %upcase(&respect_exclusions_tests12)=YES %then %do;
    proc sql;
        delete from &_stage.._COMMON_NUM where name in
            (select upcase_name from &_stage.._VARCFG where exclude_from_report='YES');
        delete from &_stage.._COMMON_CHAR where name in
            (select upcase_name from &_stage.._VARCFG where exclude_from_report='YES');
        delete from &_stage..RECON_TYPE_FORMAT_DIFFS where name in
            (select upcase_name from &_stage.._VARCFG where exclude_from_report='YES');
        delete from &_stage..RECON_VARS_ONLY_IN_ONE where name in
            (select upcase_name from &_stage.._VARCFG where exclude_from_report='YES');
    quit;
%end;
/*------------------------------------------------------------------*/
/* Build space-separated var lists used in TRANSPOSE steps (robust) */
/*------------------------------------------------------------------*/
%local _num_list _char_list;
%let _num_list=; %let _char_list=;
proc sql noprint;
    select name into :_num_list  separated by ' ' from &_stage.._COMMON_NUM;
    select name into :_char_list separated by ' ' from &_stage.._COMMON_CHAR;
quit;
/* Optional one-liner to confirm at run time (remove later) */
/* %put NOTE: (DRR) _char_list = &_char_list; */



/*------------------------------------------------------------------*/
/* Compute SELECT list & JOIN condition strings for SQL joins       */
/* - &_select_keys_a:    a.key1, a.key2, ...                        */
/* - &_on_keys_eq:       a.key1=b.key1 AND a.key2=b.key2 AND ...    */
/*------------------------------------------------------------------*/
%let _select_keys_a=;
%let _on_keys_eq=;
%let _k_i=1;
%do %while(%length(%scan(&_keys_clean,&_k_i,%str( ))));
    %let _k=%scan(&_keys_clean,&_k_i,%str( ));
    %if &_k_i=1 %then %do;
        %let _select_keys_a = a.&_k;
        %let _on_keys_eq    = a.&_k=b.&_k;
    %end;
    %else %do;
        %let _select_keys_a = &_select_keys_a, a.&_k;
        %let _on_keys_eq    = &_on_keys_eq and a.&_k=b.&_k;
    %end;
    %let _k_i=%eval(&_k_i+1);
%end;

/*------------------------------------------------------------------*/
/* Build predicate requiring ALL keys NOT MISSING                   */
/* - used to EXCLUDE blank-key rows in by-key summary and denominator */
/* - missing() works for both character and numeric in PROC SQL      */
/*------------------------------------------------------------------*/
%let _keys_present_pred=;
%let _k_i=1;
%do %while(%length(%scan(&_keys_clean,&_k_i,%str( ))));
    %let _k=%scan(&_keys_clean,&_k_i,%str( ));
    %if &_k_i=1 %then %let _keys_present_pred = (not missing(&_k));
    %else             %let _keys_present_pred = &_keys_present_pred and (not missing(&_k));
    %let _k_i=%eval(&_k_i+1);
%end;
%if %length(&_keys_present_pred)=0 %then %let _keys_present_pred=1=1;

/*==========================================================================*/
/* TEST (2): VALUE DIFFERENCES - NUMERIC                                    */
/* - TRANSPOSE A and B to long shape: (keys, variable->name, col1->value)   */
/* - INNER JOIN by (variable name + keys)                                   */
/* - Attach VAR_CONFIG tolerances, apply class overrides (NUMERIC/DATE/TIME/DATETIME) */
/* - For NUMERIC: require BOTH absolute and relative tolerances when both provided  */
/* - EPS guard keeps comparisons stable near zero                           */
/*==========================================================================*/
%if %length(&_num_list)>0 and &_n_matched>0 %then %do;
  /* RC2: fix the generated value column at COL1. A legal source _NAME_ can otherwise supply output names, even if it is absent from VAR. */
  proc sort data=&_dsA out=&_stage.._A_num_keep;
  by &_keys_clean; run;
  proc sort data=&_dsB out=&_stage.._B_num_keep; by &_keys_clean; run;

  proc transpose data=&_stage.._A_num_keep out=&_stage.._A_num_long name=name prefix=COL;
    by &_keys_clean;
    var &_num_list;
    format &_keys_clean &_num_list;
  run;
  proc transpose data=&_stage.._B_num_keep out=&_stage.._B_num_long name=name prefix=COL;
    by &_keys_clean;
    var &_num_list;
    format &_keys_clean &_num_list;
  run;

  /* normalize names and capture numeric value columns */
  data &_stage.._A_num_long;
    set &_stage.._A_num_long;
    length upcase_name $32;
    upcase_name=upcase(name);
    valueA=col1;
    drop col1;
  run;

  data &_stage.._B_num_long;
    set &_stage.._B_num_long;
    length upcase_name $32;
    upcase_name=upcase(name);
    valueB=col1;
    drop col1;
  run;

  /* INNER JOIN on (variable name + keys) to align A/B values */
  proc sql;
    create table &_stage.._NUM_JOIN as
    select a.upcase_name as upcase_name, &_select_keys_a, a.valueA, b.valueB
    from &_stage.._A_num_long a inner join &_stage.._B_num_long b
      on a.upcase_name=b.upcase_name and &_on_keys_eq;
  quit;

  /* attach tolerances/class overrides from VAR_CONFIG */
  proc sql;
    create table &_stage.._NUM_JOIN_CFG as
    select j.*, v.class_override, v.num_tol, v.date_tol_days, v.time_tol_secs, v.datetime_tol_secs, v.delta_pct_tol,
           v.exclude_from_report
    from &_stage.._NUM_JOIN j
    left join &_stage.._VARCFG v
    on j.upcase_name = v.upcase_name;
  quit;

  /* evaluate differences using tolerances */
  data &_stage..RECON_VALUE_DIFFS_LONG_NUM;
    length category $24 item $32 valueA_c valueB_c $200 type $10 notes $200;
    set &_stage.._NUM_JOIN_CFG;
    category='VALUE_DIFF'; item=upcase_name; notes='';
    /* choose comparison class: overridden or inferred as NUMERIC */
    length _cls $9;
    _cls = coalescec(class_override, 'NUMERIC');

    /* load tolerances into local working vars (retain for speed) */
    retain _ntol _ptol 0 _dtol 0 _ttol 0;
    /* numeric + date/time/datetime tolerances */
    _ntol = coalesce(num_tol,0);
    _ptol = coalesce(delta_pct_tol,.);
    _dtol = coalesce(datetime_tol_secs,0);
    _ttol = coalesce(time_tol_secs,0);
    length _dtdays 8; _dtdays = coalesce(date_tol_days,0);

    /* RC audit: arithmetic on missing values cannot identify a missing/present change. */
    length isdiff _absdiff _rel delta_abs delta_pct 8;
    if missing(valueA) or missing(valueB) then isdiff=(valueA ne valueB);
    else do;
        _absdiff=abs(valueA-valueB);
        if max(abs(valueA),abs(valueB))=0 then _rel=0;
        else _rel=_absdiff/max(abs(valueA),abs(valueB));
        select (_cls);
            when ('DATETIME') isdiff=(_absdiff>_dtol);
            when ('TIME')     isdiff=(_absdiff>_ttol);
            when ('DATE')     isdiff=(_absdiff>_dtdays);
            otherwise isdiff=(_absdiff>_ntol and (missing(_ptol) or _rel>_ptol));
        end;
        %if %upcase(&add_numeric_deltas)=YES %then %do;
            delta_abs=_absdiff; delta_pct=_rel;
        %end;
    end;

    /* render values according to class for human-readable output */
    if isdiff then do;
        select (_cls);
            when ('DATETIME') do; valueA_c=strip(put(valueA, datetime19.)); valueB_c=strip(put(valueB, datetime19.)); type='datetime'; end;
            when ('TIME')     do; valueA_c=strip(put(valueA, time8.));
                                  valueB_c=strip(put(valueB, time8.));      type='time';     end;
            when ('DATE')     do; valueA_c=strip(put(valueA, date9.));      valueB_c=strip(put(valueB, date9.));      type='date';     end;
            otherwise         do; valueA_c=strip(put(valueA, best32.));     valueB_c=strip(put(valueB, best32.));     type='numeric';  end;
        end;
        if missing(valueA) then valueA_c=strip(put(valueA,best32.));
        if missing(valueB) then valueB_c=strip(put(valueB,best32.));
        output;
    end;
    /* drop working variables to keep final dataset clean */
    drop _cls _ntol _ptol _dtol _ttol _dtdays isdiff valueA valueB _absdiff _rel;
  run;

%end;
%else %do;
    /* if no common numeric vars, create empty shell for union */
    data &_stage..RECON_VALUE_DIFFS_LONG_NUM;
        length category $24 item $32 valueA_c valueB_c $200 type $10 notes $200;
        if 0 then set &_dsA(keep=&_keys_clean); stop;
    run;
%end;

/*==========================================================================*/
/* TEST (2): VALUE DIFFERENCES - CHARACTER                                  */
/* - TRANSPOSE A and B to long shape for character variables                */
/* - Apply trim/upper normalization (per VAR_CONFIG or defaults)            */
/*==========================================================================*/
%if %length(&_char_list)>0 and &_n_matched>0 %then %do;
    proc sort data=&_dsA out=&_stage.._A_char_keep; by &_keys_clean; run;
    proc sort data=&_dsB out=&_stage.._B_char_keep; by &_keys_clean; run;

    /* Same explicit value-column contract as the numeric path. */
    proc transpose data=&_stage.._A_char_keep out=&_stage.._A_char_long name=name prefix=COL;
        by &_keys_clean;
        var &_char_list;
        format &_keys_clean &_char_list;
    run;

    proc transpose data=&_stage.._B_char_keep out=&_stage.._B_char_long name=name prefix=COL;
        by &_keys_clean;
        var &_char_list;
        format &_keys_clean &_char_list;
    run;

    data &_stage.._A_char_long;
        set &_stage.._A_char_long(rename=(col1=raw_a));
        length upcase_name $32;
        upcase_name=upcase(name);
    run;

    data &_stage.._B_char_long;
        set &_stage.._B_char_long(rename=(col1=raw_b));
        length upcase_name $32;
        upcase_name=upcase(name);
    run;

    proc sql;
        create table &_stage.._CHAR_JOIN as
        select a.upcase_name as upcase_name, &_select_keys_a, a.raw_a, b.raw_b
        from &_stage.._A_char_long a inner join &_stage.._B_char_long b
          on a.upcase_name=b.upcase_name and &_on_keys_eq;
    quit;

    /* attach char normalization flags (trim/upper) */
    proc sql;
        create table &_stage.._CHAR_JOIN_CFG as
        select j.*, v.char_trim, v.char_upper, v.exclude_from_report
        from &_stage.._CHAR_JOIN j
        left join &_stage.._VARCFG v on j.upcase_name=v.upcase_name;
    quit;

    data &_stage..RECON_VALUE_DIFFS_LONG_CHAR(drop=raw_a raw_b)
         &_stage..RECON_CHAR_LONG_VALUES(keep=&_keys_clean item raw_a raw_b);
        length category $24 item $32 valueA_c valueB_c $200 type $10 notes $200;
        set &_stage.._CHAR_JOIN_CFG;
        category='VALUE_DIFF'; item=upcase_name; type='char';
        notes='';

        /* copy into working buffers (_a/_b) for normalization */
        length _a _b $32767;
        _a=raw_a; _b=raw_b;
        /* per-var trim and upper flags (YES/NO strings) */
        if upcase(coalescec(char_trim,'NO'))='YES' then do; _a=strip(_a); _b=strip(_b); end;
        if upcase(coalescec(char_upper,'NO'))='YES' then do; _a=upcase(_a); _b=upcase(_b); end;

        /* RC audit: compare full source strings before rendering a display prefix. */
        if _a ne _b then do;
            valueA_c=substrn(raw_a,1,&value_len_max);
            valueB_c=substrn(raw_b,1,&value_len_max);
            if max(lengthn(raw_a),lengthn(raw_b))>&value_len_max then do;
                notes='Displayed values shortened; source strings differ.';
                %if %upcase(&longvals_enable)=YES %then %do;
                    output &_stage..RECON_CHAR_LONG_VALUES;
                %end;
            end;
            output &_stage..RECON_VALUE_DIFFS_LONG_CHAR;
        end;
        drop _a _b;
    run;

%end;
%else %do;
    data &_stage..RECON_VALUE_DIFFS_LONG_CHAR;
        length category $24 item $32 valueA_c valueB_c $200 type $10 notes $200;
        stop;
    run;
    data &_stage..RECON_CHAR_LONG_VALUES;
        if 0 then set &_dsA(keep=&_keys_clean);
        length item $32 raw_a raw_b $1; stop;
    run;
%end;

/*------------------------------------------------------------------*/
/* Unified VALUE_DIFF long table: numeric + char                    */
/*------------------------------------------------------------------*/
data &_stage..RECON_VALUE_DIFFS_LONG;
    length upcase_name $32; /* unify to avoid length mismatch warnings */
    set &_stage..RECON_VALUE_DIFFS_LONG_NUM &_stage..RECON_VALUE_DIFFS_LONG_CHAR;
run;

/*------------------------------------------------------------------*/
/* FINAL REPORT construction                                        */
/* - KEY_ONLY_IN_ONE                                                */
/* - VALUE_DIFF (human-readable valueA/valueB)                      */
/* - TYPE_OR_FORMAT_DIFF                                            */
/*------------------------------------------------------------------*/
/* TYPE/FORMAT to final report rows (valueA/valueB carry type+fmt info) */
data &_stage.._FR_TYPEFMT_BASE;
    length category $24 item $32 valueA valueB $200 type $10 notes $200;
    set &_stage..RECON_TYPE_FORMAT_DIFFS;
    category='TYPE_OR_FORMAT_DIFF'; item=name; type='';
    valueA=cats('type=',typeA,', len=',lengthA,', fmt=',fmtA_norm);
    valueB=cats('type=',typeB,', len=',lengthB,', fmt=',fmtB_norm);
    notes='';
run;

/* VALUE_DIFF rows: move rendered valueA_c/valueB_c into final valueA/valueB */
data &_stage.._FR_VALUES_BASE;
    set &_stage..RECON_VALUE_DIFFS_LONG;
    length valueA valueB $200;
    valueA=valueA_c; valueB=valueB_c;
    drop valueA_c valueB_c;
run;



/* KEYS-only rows (already in final shape) */
data &_stage.._FR_KEYS;
    set &_stage..RECON_KEYS_ONLY_IN_ONE;
run;

/* Respect exclusions (Tests 1&2) when requested */
%if %upcase(&respect_exclusions_tests12)=YES %then %do;

/* build exclusion list from VAR_CONFIG once */
proc sql;
    create table &_stage.._EXCL as
    select upcase_name from &_stage.._VARCFG where upcase(exclude_from_report)='YES';
quit;

/* drop excluded VALUE_DIFF variables */
proc sql;
    create table &_stage.._FR_VALUES as
    select v.* from &_stage.._FR_VALUES_BASE v
    left join &_stage.._EXCL e on upcase(v.item)=e.upcase_name
    where e.upcase_name is null;
/* drop excluded TYPE/FORMAT variables */
    create table &_stage.._FR_TYPEFMT as
    select t.* from &_stage.._FR_TYPEFMT_BASE t
    left join &_stage.._EXCL e on upcase(t.item)=e.upcase_name
    where e.upcase_name is null;
quit;

%end;
%else %do;
    data &_stage.._FR_VALUES;  set &_stage.._FR_VALUES_BASE;  run;
    data &_stage.._FR_TYPEFMT; set &_stage.._FR_TYPEFMT_BASE; run;
%end;

/* final report union + severity rank */
data &_stage..RECON_FINAL_REPORT;
    set &_stage.._FR_KEYS &_stage.._FR_VALUES &_stage.._FR_TYPEFMT;
    length severity_rank $2;
    select(category);
      when ('KEY_ONLY_IN_ONE') severity_rank='1';
      when ('TYPE_OR_FORMAT_DIFF') severity_rank='2';
      when ('VALUE_DIFF') severity_rank='3';
      otherwise severity_rank='9';
    end;
run;

/* RC audit: denominator comes directly from full, valid matched identities.
   A CSV sample only changes what is printed. All summary tables are rebuilt. */
proc sql noprint;
    create table &_stage.._fields as
        select name from &_stage.._COMMON_NUM union select name from &_stage.._COMMON_CHAR;
    create table &_stage.._counts as
        select item,count(*) as n_keys_differ from &_stage.._FR_VALUES group by item;
    create table &_stage..RECON_FINAL_SUMMARY_BY_VARIABLE as
        select f.name as variable, &_n_matched as n_matched_keys,
               coalesce(c.n_keys_differ,0) as n_keys_differ,
               case when &_n_matched>0 then calculated n_keys_differ/max(1,&_n_matched) else . end as diff_rate
        from &_stage.._fields f left join &_stage.._counts c on f.name=c.item
        order by variable;
    create table &_stage..RECON_FINAL_SUMMARY_COUNTS as
        select category,count(*) as n_differences from &_stage..RECON_FINAL_REPORT group by category;
    create table &_stage..RECON_FINAL_SUMMARY_BY_KEY as
        select &_keys_comma,sum(category='VALUE_DIFF') as n_value_diffs
        from &_stage..RECON_FINAL_REPORT where &_keys_present_pred group by &_keys_comma;
    select count(*) into :_nrows trimmed from &_stage..RECON_FINAL_REPORT;
quit;
%if &syscc>4 %then %do; %let DRR_MESSAGE=SAS reported an error in the staged comparisons.; %goto _exit; %end;

/* Empty current shells prevent stale optional results after an identical rerun. */
data &_stage..RECON_FINAL_WIDE_BY_KEY;
    if 0 then set &_dsA(keep=&_keys_clean); stop;
run;
data &_stage..RECON_WIDE_COLUMNS;
    length item stem a_column b_column $32; stop;
run;
%if %upcase(&add_wide_view)=YES %then %do;
    proc sort data=&_stage..RECON_FINAL_SUMMARY_BY_VARIABLE(where=(n_keys_differ>0)) out=&_stage.._ranked;
        by descending &wide_rank_metric variable;
    run;
    data &_stage..RECON_WIDE_COLUMNS;
        length item stem a_column b_column $32;
        set &_stage.._ranked(obs=&wide_max_items);
        item=variable; stem=item;
        /* A_ and B_ consume two of the 32 bytes allowed for a V7 variable. */
        if lengthn(item)>30 then stem=substr(put(md5(strip(item)),$hex32.),1,30);
        a_column=cats('A_',stem); b_column=cats('B_',stem);
        keep item stem a_column b_column;
    run;
    proc sql noprint;
        select count(*), count(*)-count(distinct stem) into :_nwide trimmed,:_bad trimmed
          from &_stage..RECON_WIDE_COLUMNS;
        select count(*) into :_n trimmed from &_stage..RECON_WIDE_COLUMNS w
          inner join &_stage.._KEYS_LIST k on k.name=w.a_column or k.name=w.b_column;
    quit;
    %if &_bad or &_n %then %do;
        %let DRR_MESSAGE=Wide column name conflicts with a key or another field. Rerun with add_wide_view=NO.;
        %goto _exit;
    %end;
    %if &_nwide>0 %then %do;
        proc sql;
            create table &_stage.._wide_cells as
              select v.*,w.stem from &_stage.._FR_VALUES v inner join &_stage..RECON_WIDE_COLUMNS w
              on v.item=w.item order by &_keys_comma;
        quit;
        proc transpose data=&_stage.._wide_cells out=&_stage.._wideA(drop=_NAME_) prefix=A_;
            by &_keys_clean; id stem; var valueA;
        run;
        proc transpose data=&_stage.._wide_cells out=&_stage.._wideB(drop=_NAME_) prefix=B_;
            by &_keys_clean; id stem; var valueB;
        run;
        data &_stage..RECON_FINAL_WIDE_BY_KEY;
            merge &_stage.._wideA &_stage.._wideB; by &_keys_clean;
        run;
    %end;
%end;
data &_stage..RECON_EFFECTIVE_POLICY;
    set &_stage.._VARCFG;
run;
proc sql noprint; select count(*) into :_effective_count trimmed from &_stage..RECON_EFFECTIVE_POLICY; quit;
%let _scope=DISABLED;
%let _fr_for_csv=&_stage..RECON_FINAL_REPORT;
%if %upcase(&export_csv)=YES %then %do;
    %let _scope=FULL;
    %if %upcase(&csv_auto_guard)=YES and &_nrows>&csv_max_rows %then %do;
        %if %upcase(&csv_sample_on_guard)=NO %then %do;
            %let DRR_MESSAGE=Full CSV exceeds csv_max_rows and sampling is disabled. Adjust the export settings.;
            %goto _exit;
        %end;
        %let _scope=SAMPLE;
        proc sql;
            create table &_stage.._ordered as select * from &_stage..RECON_FINAL_REPORT
            %if %upcase(&csv_sample_include_typefmt)=NO %then %do;
                where category ne 'TYPE_OR_FORMAT_DIFF'
            %end;
            order by case when category='TYPE_OR_FORMAT_DIFF' then 0 else 1 end,
                     severity_rank, &_keys_comma, item;
        quit;
        data &_stage.._sample; set &_stage.._ordered(obs=&csv_max_rows); run;
        %let _fr_for_csv=&_stage.._sample;
    %end;
%end;
data &_stage..RECON_RUN_METADATA;
    length macro_version $32 run_id $32 run_dttm 8 dA dB var_config $41 keys $1024 options $1000 csv_scope $8;
    format run_dttm datetime19.;
    macro_version='native-review-2'; run_id="&_runtoken"; run_dttm=datetime();
    dA=symget('_dsA'); dB=symget('_dsB'); var_config=symget('var_config'); keys=symget('_keys_clean');
    options=catx(' ',cats('wide=',symget('add_wide_view')),cats('wide_max=',symget('wide_max_items')),
        cats('wide_rank=',symget('wide_rank_metric')),cats('exclude=',symget('respect_exclusions_tests12')),
        cats('check_keys_unique=',symget('check_keys_unique')),cats('numeric_deltas=',symget('add_numeric_deltas')),
        cats('longvals=',symget('longvals_enable')),cats('value_len=',symget('value_len_max')),
        cats('csv_guard=',symget('csv_auto_guard')),cats('csv_cap=',symget('csv_max_rows')),
        cats('sample_on_guard=',symget('csv_sample_on_guard')),cats('include_typefmt=',symget('csv_sample_include_typefmt')));
    rows_A=&_nA; rows_B=&_nB; matched_keys=&_n_matched; discrepancy_rows=&_nrows;
    csv_scope="&_scope"; policy_rows=&_effective_count;
run;
%if &syscc>4 %then %do; %let DRR_MESSAGE=Staged report failed. Prior destination retained.; %goto _exit; %end;

/* Publish only complete staged results. PROC COPY crosses physical libraries;
   SAS does not commit multiple files atomically. Use a new output library per
   audited run and archive it only after the success status and receipt agree. */
%if %upcase(&export_csv)=YES %then %do;
    proc export data=&_fr_for_csv outfile="&_csv_path/recon_final_report.csv" dbms=csv replace; run;
    %do _i=1 %to 3;
        %let _target=%scan(recon_final_summary_counts recon_final_summary_by_key recon_final_summary_by_variable,&_i);
        proc export data=&_stage..&_target outfile="&_csv_path/&_target..csv" dbms=csv replace; run;
    %end;
    %if &syscc>4 %then %do; %let DRR_MESSAGE=CSV export failed. Discard partial CSVs and retry in a fresh directory.; %goto _exit; %end;
%end;
proc copy in=&_stage out=&outlib memtype=data;
  select RECON_DUPLICATE_KEYS_A RECON_DUPLICATE_KEYS_B RECON_EFFECTIVE_POLICY
         RECON_VARS_ONLY_IN_ONE RECON_TYPE_FORMAT_DIFFS RECON_KEYS_ONLY_IN_ONE
         RECON_VALUE_DIFFS_LONG_NUM RECON_VALUE_DIFFS_LONG_CHAR RECON_VALUE_DIFFS_LONG
         RECON_CHAR_LONG_VALUES RECON_FINAL_REPORT RECON_FINAL_SUMMARY_COUNTS
         RECON_FINAL_SUMMARY_BY_KEY RECON_FINAL_SUMMARY_BY_VARIABLE
         RECON_FINAL_WIDE_BY_KEY RECON_WIDE_COLUMNS;
run;
%if &syscc>4 %then %do; %let DRR_MESSAGE=Copy to the output library failed. Discard incomplete destination.; %goto _exit; %end;
proc copy in=&_stage out=&outlib memtype=data; select RECON_RUN_METADATA; run;
%if &syscc>4 %then %do; %let DRR_MESSAGE=Run receipt copy failed. Discard incomplete destination.; %goto _exit; %end;
proc sql noprint;
    select count(*) into :_n trimmed from &outlib..RECON_RUN_METADATA where run_id="&_runtoken";
quit;
%if &syscc>4 or &_n ne 1 %then %do;
    %let DRR_MESSAGE=Installed receipt does not match this run. Discard incomplete destination.; %goto _exit;
%end;
%let DRR_RUN_ID=&_runtoken;
%let DRR_STATUS=SUCCESS;
%let DRR_MESSAGE=Run &_runtoken completed; /* Run ID is available in RECON_RUN_METADATA. */

%_exit:
/* The library was allocated exclusively by this invocation. */
%if %length(%superq(_stage)) %then %do;
    proc datasets lib=&_stage kill nolist; quit;
    libname &_stage clear;
    data _null_;
        length ref $8;
        rc=filename(ref,symget('_folder'));
        if rc=0 then do; rc=fdelete(ref); rc=filename(ref); end;
    run;
%end;
%put NOTE: (DRR) &DRR_STATUS - &DRR_MESSAGE;
%mend DATASET_RECONCILIATION_REPORT;
