/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.webbeans.corespi.scanner;


import static java.util.function.Function.identity;
import static java.util.stream.Collectors.toMap;

import org.apache.webbeans.config.OWBLogConst;
import org.apache.webbeans.config.OpenWebBeansConfiguration;
import org.apache.webbeans.config.WebBeansContext;
import org.apache.webbeans.corespi.scanner.xbean.CdiArchive;
import org.apache.webbeans.corespi.scanner.xbean.OwbAnnotationFinder;
import org.apache.webbeans.exception.WebBeansDeploymentException;
import org.apache.webbeans.logger.WebBeansLoggerFacade;
import org.apache.webbeans.spi.BDABeansXmlScanner;
import org.apache.webbeans.spi.BdaScannerService;
import org.apache.webbeans.spi.BeanArchiveService;
import org.apache.webbeans.spi.BeanArchiveService.BeanDiscoveryMode;
import org.apache.webbeans.util.ClassUtil;
import org.apache.webbeans.util.UrlSet;
import org.apache.webbeans.util.WebBeansUtil;
import org.apache.xbean.finder.AnnotationFinder;
import org.apache.xbean.finder.ClassLoaders;
import org.apache.xbean.finder.archive.Archive;
import org.apache.xbean.finder.filter.Filter;
import org.apache.xbean.finder.util.Files;

import jakarta.decorator.Decorator;
import jakarta.enterprise.context.Dependent;
import jakarta.interceptor.Interceptor;

import java.io.File;
import java.io.IOException;
import java.lang.annotation.Annotation;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.Level;
import java.util.logging.Logger;

public abstract class AbstractMetaDataDiscovery implements BdaScannerService
{
    protected static final Logger logger = WebBeansLoggerFacade.getLogger(AbstractMetaDataDiscovery.class);

    public static final String META_INF_BEANS_XML = "META-INF/beans.xml";

    // via constant to also adopt to shading.
    private static final String DEPENDENT_CLASS = Dependent.class.getName();

    private Map<String, Boolean> annotationCache = new HashMap<>();

    private BeanArchiveService beanArchiveService;

    /**
     * Location of the beans.xml files.
     * Since CDI-1.1 (OWB-2.0) this also includes 'implicit bean archives.
     * Means URLs of JARs which do not have a beans.xml marker file.
     */
    private final UrlSet beanArchiveLocations = new UrlSet();

    /**
     * This Map contains the corresponding deployment URL for each beans.xml locations.
     *
     * key: the beans.xml externalForm
     * value: the corresponding base URL
     *
     * We store this information since not all containers and storages do support
     * new URL(...).
     */
    protected final Map<String, URL> beanDeploymentUrls = new HashMap<>();

    /**
     * for having proper scan mode 'SCOPED' support we need to know which bean class
     * has which beans.xml.
     */
    private Map<BeanArchiveService.BeanArchiveInformation, Set<Class<?>>> beanClassesPerBda;

    protected List<OwbAnnotationFinder> annotationFinders;


    protected String[] scanningExcludes;

    protected ClassLoader loader;
    protected boolean isBDAScannerEnabled;
    protected BDABeansXmlScanner bdaBeansXmlScanner;
    protected WebBeansContext webBeansContext;

    protected void initFinder()
    {
        if (annotationFinders != null)
        {
            return;
        }

        annotationFinders = new ArrayList<>();

        final WebBeansContext webBeansContext = webBeansContext();
        if (beanArchiveService == null)
        {
            beanArchiveService = webBeansContext.getBeanArchiveService();
        }

        final Filter userFilter = webBeansContext.getService(Filter.class);
        Map<String, URL> beanDeploymentUrls = getBeanDeploymentUrls();
        if (!webBeansContext.getOpenWebBeansConfiguration().getScanExtensionJars())
        {
            webBeansContext.getExtensionLoader().loadExtensionServices();

            final Set<URL> extensionJars = webBeansContext.getExtensionLoader().getExtensionJars();
            beanDeploymentUrls = extensionJars.isEmpty() ? beanDeploymentUrls : beanDeploymentUrls.entrySet().stream()
                    .filter(it -> !extensionJars.contains(it.getValue()))
                    .collect(toMap(Map.Entry::getKey, Map.Entry::getValue));
            extensionJars.clear(); // no more needed
        }

        int numCpus = Runtime.getRuntime().availableProcessors();
        int numThreads = Math.min(webBeansContext.getOpenWebBeansConfiguration().getScannerServiceMaxThreads(), numCpus);

        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        List<CompletableFuture<OwbAnnotationFinder>> futures = new ArrayList<>(beanDeploymentUrls.size());

        try
        {
            for (URL beanDeploymentUrl : beanDeploymentUrls.values())
            {
                futures.add(CompletableFuture.supplyAsync(() -> {
                    CdiArchive archive = new CdiArchive(
                        beanArchiveService, WebBeansUtil.getCurrentClassLoader(),
                        Collections.singletonList(beanDeploymentUrl), userFilter, getAdditionalArchive());
                    return new OwbAnnotationFinder(archive);
                }, executor));
            }

            for (CompletableFuture<OwbAnnotationFinder> f : futures)
            {
                try
                {
                    annotationFinders.add(f.get());
                }
                catch (CompletionException ce)
                {
                    Throwable t = ce.getCause();
                    throw new WebBeansDeploymentException(t);
                }
                catch (ExecutionException e)
                {
                    throw new WebBeansDeploymentException(e);
                }
                catch (InterruptedException e)
                {
                    logger.info("Interrupted, aborting MetaDataDiscovery");
                }
            }
        }
        finally
        {
            executor.shutdown();
        }
    }

    protected Archive getAdditionalArchive()
    {
        return null;
    }

    /**
     * @return list of beans.xml locations or implicit bean archives
     * @deprecated just here for backward compat reasons
     */
    protected Iterable<URL> getBeanArchiveUrls()
    {
        return beanArchiveLocations;
    }

    /**
     * @return URLs of all classpath entries which
     */
    public Map<String, URL> getBeanDeploymentUrls()
    {
        return beanDeploymentUrls;
    }

    /**
     * Configure the Web Beans Container with deployment information and fills
     * annotation database and beans.xml stream database.
     *
     * @throws org.apache.webbeans.exception.WebBeansConfigurationException if any run time exception occurs
     */
    @Override
    public void scan() throws WebBeansDeploymentException
    {
        try
        {
            configure();
            initFinder();
        }
        catch (Exception e)
        {
            throw new WebBeansDeploymentException(e);
        }
    }

    protected abstract void configure();

    /**
     * Since CDI-1.1 this is actually more a 'findBdaBases' as it also
     * picks up jars without marker file.
     * This will register all 'explicit' Bean Archives, aka all
     * META-INF/beans.xml resources on the classpath. Those will
     * be added including the META-INF/beans.xml in the URL.
     *
     * We will also add all other classpath locations which do not
     * have the beans.xml marker file, the 'implicit bean archives'.
     * In this case the URL will point to the root of the classpath entry.
     *
     * @param loader the ClassLoader which should be used
     *
     * @see #getBeanArchiveUrls()
     * @see #getBeanDeploymentUrls()
     */
    protected void registerBeanArchives(ClassLoader loader)
    {
        this.loader = loader;

        try
        {
            final Set<URL> classPathUrls = ClassLoaders.findUrls(loader);
            addSystemClassPathUrls(classPathUrls);
            Map<File, URL> classpathFiles = toFiles(classPathUrls);

            // first step: get all META-INF/beans.xml marker files
            Enumeration<URL> beansXmlUrls = loader.getResources(META_INF_BEANS_XML);
            while (beansXmlUrls.hasMoreElements())
            {
                URL beansXmlUrl = beansXmlUrls.nextElement();
                addWebBeansXmlLocation(beansXmlUrl);

                if (classpathFiles == null) // handle protocols out if [jar,file] set
                {
                    // second step: remove the corresponding classpath entry if we found an explicit beans.xml
                    String beansXml = beansXmlUrl.toExternalForm();
                    beansXml = stripProtocol(beansXml);

                    Iterator<URL> cpIt = classPathUrls.iterator(); // do not use Set<URL> remove as this would trigger hashCode -> DNS
                    while (cpIt.hasNext())
                    {
                        URL cpUrl = cpIt.next();
                        if (beansXml.startsWith(stripProtocol(cpUrl.toExternalForm())))
                        {
                            cpIt.remove();
                            addDeploymentUrl(beansXml, cpUrl);
                            break;
                        }
                    }
                }
                else
                {
                    File key = Files.toFile(beansXmlUrl);
                    URL url = classpathFiles.remove(key);
                    if (url == null &&
                            "beans.xml".equals(key.getName()) &&
                            key.getParentFile() != null &&
                            "META-INF".equals(key.getParentFile().getName()))
                    {
                        key = key.getParentFile().getParentFile();
                        url = classpathFiles.remove(key);
                    }
                    if (url != null)
                    {
                        addDeploymentUrl(beansXmlUrl.toExternalForm(), url);
                    }
                }
            }

            boolean onlyBeansXmlJars = webBeansContext().getOpenWebBeansConfiguration().scanOnlyBeansXmlJars();
            if (!onlyBeansXmlJars)
            {
                // third step: remove all jars we know they do not contain any CDI beans
                filterExcludedJars(classPathUrls);
                if (classpathFiles != null)
                {
                    classpathFiles = classpathFiles.entrySet().stream()
                            .filter(e -> classPathUrls.contains(e.getValue()))
                            .collect(toMap(Map.Entry::getKey, Map.Entry::getValue));
                }

                // forth step: add all 'implicit bean archives'
                for (URL url : (classpathFiles == null ? classPathUrls : classpathFiles.values()))
                {
                    if (isBdaUrlEnabled(url))
                    {
                        addWebBeansXmlLocation(url);
                        addDeploymentUrl(url.toExternalForm(), url);
                    }
                }
            }
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    /**
     * Add the entries of the {@code java.class.path} system property which are not already known.
     *
     * {@link ClassLoaders#findUrls(ClassLoader)} walks the {@link java.net.URLClassLoader} hierarchy,
     * which since JDK 9 no longer covers the application class loader. It does fall back to
     * {@code java.class.path}, but only resolves entries which are absolute; a relative entry - as
     * used e.g. by the Arquillian SE container, which puts the deployment archive on the classpath
     * relative to the working directory - is silently dropped. Such an archive would then never be
     * discovered as an implicit bean archive.
     *
     * @param classPathUrls the urls found so far, gets extended in place
     */
    protected void addSystemClassPathUrls(final Set<URL> classPathUrls)
    {
        // java.class.path describes what the *system* class loader sees. Only fall back to it when
        // we are actually scanning that one, otherwise a custom class loader - which by design
        // exposes its own, narrower set of urls - would get the whole application classpath added.
        if (!isSystemClassLoader(loader))
        {
            return;
        }

        final String classPath = System.getProperty("java.class.path");
        if (classPath == null || classPath.isEmpty())
        {
            return;
        }

        final Set<File> known = new HashSet<>();
        for (final URL url : classPathUrls)
        {
            final File file = Files.toFile(url);
            if (file != null)
            {
                known.add(canonicalize(file));
            }
        }

        for (final String entry : classPath.split(File.pathSeparator))
        {
            if (entry.isEmpty())
            {
                continue;
            }

            final File file = canonicalize(new File(entry));
            if (!file.exists() || !known.add(file))
            {
                continue;
            }

            try
            {
                // mirror what ClassLoaders#findUrls hands out: a jar: url for archives, a file: url
                // for directories, so the rest of the scanning logic does not need to special case it
                final URL fileUrl = file.toURI().toURL();
                classPathUrls.add(file.isDirectory() ? fileUrl : new URL("jar:" + fileUrl.toExternalForm() + "!/"));
            }
            catch (final MalformedURLException e)
            {
                logger.log(Level.FINE, "Ignoring unusable classpath entry " + entry, e);
            }
        }
    }

    private static boolean isSystemClassLoader(final ClassLoader loader)
    {
        // A URLClassLoader states which urls it wants to be scanned, and findUrls() honours that.
        // Merging java.class.path into such a set would widen it beyond what the class loader
        // exposes, so only do it when the loader does not define its own urls at all - which is
        // exactly the JDK 9+ application class loader case this fallback exists for.
        for (ClassLoader current = loader; current != null; current = current.getParent())
        {
            if (current instanceof URLClassLoader)
            {
                return false;
            }
        }
        return loader != null;
    }

    private static File canonicalize(final File file)
    {
        try
        {
            return file.getCanonicalFile();
        }
        catch (final IOException e)
        {
            return file.getAbsoluteFile();
        }
    }

    protected Map<File, URL> toFiles(final Set<URL> classPathUrls)
    {
        try
        {
            final Map<File, URL> collected = classPathUrls.stream()
                    .collect(toMap(Files::toFile, identity(), (a, b) -> a));
            if (collected.containsKey(null)) // not a known protocol
            {
                return null;
            }
            return collected;
        }
        catch (final RuntimeException re)
        {
            return null;
        }
    }

    /**
     * Get rid of any protocol header from the url externalForm
     * @param urlPath
     */
    protected String stripProtocol(String urlPath)
    {
        int pos = urlPath.lastIndexOf(":/");
        if (pos > 0)
        {
            return urlPath.substring(pos+1);
        }

        return urlPath;
    }

    protected void filterExcludedJars(Set<URL> classPathUrls)
    {
        classPathUrls.removeIf(this::isExcludedJar);
    }
    
    protected boolean isExcludedJar(URL url)
    {
        String path = url.toExternalForm();   
        // TODO: should extract file path and test file.getName(), not the whole path
        // + should be configurable
        int knownJarIdx = isExcludedJar(path);
        // -Prun-its openwebbeans-tomcat7 in path but WEB-INF/classes
        if (knownJarIdx > 0 && knownJarIdx < path.indexOf(".jar"))
        {
            //X TODO this should be much more actually
            //X TODO we might need to configure it via files
            return true;
        }
        else
        {
            if (path.contains("geronimo-"))
            {
                // we could check for META-INF/maven/org.apache.geronimo.specs presence there but this is faster
                final File file = Files.toFile(url);
                if (file != null)
                {
                    final String filename = file.getName();
                    if (filename.startsWith("geronimo-") && filename.contains("_spec"))
                    {
                        return true;
                    }
                }
            }
        }
        
        return false;
    }

    protected int isExcludedJar(String path)
    {
        // lazy init - required when using DS CdiTestRunner
        initScanningExcludes();

        for (String p : scanningExcludes)
        {
            int i = path.indexOf(p);
            if (i > 0)
            {
                return i;
            }
        }
        return -1;
    }


    @Override
    public void release()
    {
        annotationFinders = null;
        loader = null;
        annotationCache.clear();
    }


    /**
     * Add an URL for a deployment later on
     * @param beansXml
     * @param cpUrl
     */
    protected void addDeploymentUrl(String beansXml, URL cpUrl)
    {
        beanDeploymentUrls.put(beansXml, cpUrl);
    }

    /**
     * This method could filter out known JARs or even JVM classpaths which
     * shall not be considered bean archives.
     *
     * @return whether the URL is a bean archive or not
     */
    protected boolean isBdaUrlEnabled(URL bdaUrl)
    {
        return true;
    }


    @Override
    public void init(Object object)
    {
        // set per BDA beans.xml flag here because setting it in constructor
        // occurs before
        // properties are loaded.
        String usage = WebBeansContext.currentInstance().getOpenWebBeansConfiguration().getProperty(OpenWebBeansConfiguration.USE_BDA_BEANSXML_SCANNER);
        isBDAScannerEnabled = Boolean.parseBoolean(usage);

        initScanningExcludes();
    }

    public void initScanningExcludes()
    {
        if (scanningExcludes == null)
        {
            OpenWebBeansConfiguration owbConfiguration = WebBeansContext.currentInstance().getOpenWebBeansConfiguration();
            String scanningExcludesProperty = owbConfiguration.getProperty(OpenWebBeansConfiguration.SCAN_EXCLUSION_PATHS);
            List<String> excludes = new ArrayList<>(owbConfiguration.splitValues(scanningExcludesProperty));

            // additional excludes are merged into the shipped list instead of replacing it, so that
            // a single extra entry does not require repeating all ~130 defaults
            excludes.addAll(owbConfiguration.splitValues(
                    owbConfiguration.getProperty(OpenWebBeansConfiguration.ADDITIONAL_SCAN_EXCLUSION_PATHS)));

            scanningExcludes = excludes.toArray(new String[0]);
        }
    }

    /**
     * add the given beans.xml path to the locations list
     * @param beanArchiveUrl location path
     */
    protected void addWebBeansXmlLocation(URL beanArchiveUrl)
    {
        // just the logging there to let children customize the way it is printed out,
        // no logic there but in doAddWebBeansXmlLocation(URL) please
        if(logger.isLoggable(Level.INFO))
        {
            logger.info("added beans archive URL: " + beanArchiveUrl.toExternalForm());
        }
        doAddWebBeansXmlLocation(beanArchiveUrl);
    }

    protected void doAddWebBeansXmlLocation(URL beanArchiveUrl)
    {
        beanArchiveLocations.add(beanArchiveUrl);

        // and also scan the bean archive!
        if (beanArchiveService == null)
        {

            beanArchiveService = webBeansContext().getBeanArchiveService();
        }

        // just to trigger the creation
        beanArchiveService.getBeanArchiveInformation(beanArchiveUrl);
    }


    /**
     * This method only gets called if the initialisation is done already.
     * It will collect all the classes from all the BDAs it can find.
     */
    public Map<BeanArchiveService.BeanArchiveInformation, Set<Class<?>>> getBeanClassesPerBda()
    {
        if (beanClassesPerBda == null)
        {
            beanClassesPerBda = new HashMap<>();
            ClassLoader loader = WebBeansUtil.getCurrentClassLoader();
            boolean dontSkipNCDFT = !(webBeansContext != null &&
                    webBeansContext.getOpenWebBeansConfiguration().isSkipNoClassDefFoundErrorTriggers());

            for (OwbAnnotationFinder annotationFinder : annotationFinders)
            {

                for (CdiArchive.FoundClasses foundClasses : annotationFinder.getCdiArchive().classesByUrl().values())
                {
                    Set<Class<?>> classSet = new HashSet<>();
                    boolean scanModeAnnotated = BeanDiscoveryMode.ANNOTATED == foundClasses.getBeanArchiveInfo().getBeanDiscoveryMode();
                    for (String className : foundClasses.getClassNames())
                    {
                        try
                        {
                            if (scanModeAnnotated)
                            {
                                // in this case we need to find out whether we should keep this class in the Archive
                                AnnotationFinder.ClassInfo classInfo = annotationFinder.getClassInfo(className);
                                if (classInfo == null || !isBeanAnnotatedClass(classInfo))
                                {
                                    continue;
                                }
                            }

                            Class<?> clazz = ClassUtil.getClassFromName(className, loader, dontSkipNCDFT);
                            if (clazz != null)
                            {
                                // we can add this class cause it has been loaded completely
                                classSet.add(clazz);
                            }
                        }
                        catch (NoClassDefFoundError e)
                        {
                            if (isAnonymous(className))
                            {
                                if (logger.isLoggable(Level.FINE))
                                {
                                    logger.log(Level.FINE, OWBLogConst.WARN_0018, new Object[]{className, e.toString()});
                                }
                            }
                            else if (logger.isLoggable(Level.WARNING))
                            {
                                logger.log(Level.WARNING, OWBLogConst.WARN_0018, new Object[]{className, e.toString()});
                            }
                        }
                    }

                    beanClassesPerBda.put(foundClasses.getBeanArchiveInfo(), classSet);
                }
            }
        }
        return beanClassesPerBda;
    }

    private boolean isAnonymous(final String className)
    {
        final int start = className.lastIndexOf('$');
        if (start <= 0)
        {
            return false;
        }
        try
        {
            Integer.parseInt(className.substring(start + 1));
            return true;
        }
        catch (final NumberFormatException nfe)
        {
            return false;
        }
    }

    /* (non-Javadoc)
     * @see org.apache.webbeans.corespi.ScannerService#getBeanClasses()
     */
    @Override
    public Set<Class<?>> getBeanClasses()
    {
        // do nothing, getBeanClasses() should not get invoked anymore
        return Collections.EMPTY_SET;
    }

    /**
     * This method is called for classes from bean archives with
     * bean-discovery-mode 'annotated'.
     *
     * This method is intended to be overwritten in integration scenarios and e.g.
     * allows to add other criterias for keeping the class.
     *
     * @param classInfo
     * @return true if this class should be kept and further get picked up as CDI Bean
     */
    protected boolean isBeanAnnotatedClass(AnnotationFinder.ClassInfo classInfo)
    {
        // check whether this class has 'scope' annotations or a stereotype
        for (AnnotationFinder.AnnotationInfo annotationInfo : classInfo.getAnnotations())
        {
            if (Interceptor.class.getName().equals(annotationInfo.getName()) ||
                    Decorator.class.getName().equals(annotationInfo.getName()) ||
                    isBeanAnnotation(annotationInfo))
            {
                return true;
            }
        }
        return false;
    }

    protected boolean isBeanAnnotation(AnnotationFinder.AnnotationInfo annotationInfo)
    {
        String annotationName = annotationInfo.getName();

        Boolean isBeanAnnotation = annotationCache.get(annotationName);
        if (isBeanAnnotation != null)
        {
            return isBeanAnnotation;
        }

        try
        {
            Class<? extends Annotation> annotationType = (Class<? extends Annotation>) WebBeansUtil.getCurrentClassLoader().loadClass(annotationName);

            isBeanAnnotation = DEPENDENT_CLASS.equals(annotationName) || webBeansContext().getBeanManagerImpl().isNormalScope(annotationType);
            if (!isBeanAnnotation)
            {
                isBeanAnnotation = webBeansContext().getBeanManagerImpl().isStereotype(annotationType);
            }
            annotationCache.put(annotationName, isBeanAnnotation);

            return isBeanAnnotation;
        }
        catch (ClassNotFoundException e)
        {
            return false;
        }
    }


    @Override
    public Set<URL> getBeanXmls()
    {
        return Collections.unmodifiableSet(beanArchiveLocations);
    }

    @Override
    public BDABeansXmlScanner getBDABeansXmlScanner()
    {
        return bdaBeansXmlScanner;
    }

    @Override
    public boolean isBDABeansXmlScanningEnabled()
    {
        return isBDAScannerEnabled;
    }

    protected WebBeansContext webBeansContext()
    {
        if (webBeansContext == null)
        {
            webBeansContext = WebBeansContext.getInstance();
        }
        return WebBeansContext.getInstance();
    }
}
