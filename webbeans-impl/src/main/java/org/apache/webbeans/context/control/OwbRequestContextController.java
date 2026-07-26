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

package org.apache.webbeans.context.control;

import org.apache.webbeans.config.WebBeansContext;
import org.apache.webbeans.intercept.RequestScopedBeanInterceptorHandler;
import org.apache.webbeans.spi.ContextsService;

import jakarta.enterprise.context.ContextNotActiveException;
import jakarta.enterprise.context.RequestScoped;
import jakarta.enterprise.context.control.RequestContextController;
import jakarta.enterprise.context.spi.Context;

public class OwbRequestContextController implements RequestContextController
{
    private final ContextsService contextsService;
    private boolean enabled;

    OwbRequestContextController(final WebBeansContext context)
    {
        this.contextsService = context.getContextsService();
    }

    @Override
    public boolean activate()
    {
        final Context ctx = contextsService.getCurrentContext(RequestScoped.class, false);
        if (ctx != null && ctx.isActive())
        {
            // somebody already activated a request context, this is a no-op.
            // do NOT reset 'enabled' here: if this controller started the context
            // itself earlier it still owns it and has to end it on deactivate().
            return false;
        }

        contextsService.startContext(RequestScoped.class, null);
        enabled = true;
        return true;
    }

    @Override
    public void deactivate() throws ContextNotActiveException
    {
        if (enabled)
        {
            contextsService.endContext(RequestScoped.class, null);
            RequestScopedBeanInterceptorHandler.removeThreadLocals();
            enabled = false;
            return;
        }

        // this controller did not activate the context, so it may only be a no-op
        // if there is an active context which was activated by somebody else.
        final Context ctx = contextsService.getCurrentContext(RequestScoped.class, false);
        if (ctx == null || !ctx.isActive())
        {
            throw new ContextNotActiveException("No active request context to deactivate");
        }
    }
}
